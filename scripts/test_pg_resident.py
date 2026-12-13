#!/usr/bin/env python3
"""Actual resident PG Portal engine -> owned plan -> master/Worker -> native rows."""
import argparse
import getpass
import ctypes
import hashlib
import os
import json
import math
import re
import sys
import signal
import shutil
import shlex
from collections import Counter
from decimal import Decimal
from pathlib import Path
from test_fixture_cleanup import cleanup_frontend
import struct
import subprocess
import tempfile
import time
import duckdb
from test_pg_custom_scan import Client,packet
from test_worker_resources import rpc
from pg_frontend import identifier
from pg_native_query_checks import assert_composition as assert_native_wire_composition
from pg_native_query_checks import assert_complete_global_window, assert_global_ntile_phases
from native_oracle_sql import native_count_sql as oracle_count_sql,native_numeric_sql as oracle_numeric_sql,prepared_definition,prepared_reference
from plan_description import input_summaries,stage_sections as explain_stage_sections,task_count as explain_task_count,task_counts as explain_task_counts,source_stages
ROOT=Path(__file__).resolve().parents[1]

def literal(s):return "'"+str(s).replace("'","''")+"'"
def bind_test_source(socket_path, relation, source, schema='business'):
    """Use the CLI's SQL and fresh backends, without launching Python/psql per table."""
    def execute(sql):
        client=Client(socket_path)
        try:
            client.socket.settimeout(30)
            rows,errors,_,_=client.query(sql)
            if errors:raise AssertionError((sql,errors))
            return rows
        finally:
            client.socket.close()
    ddl=execute('SELECT pg_catalog.lemo_source_ddl('+','.join(literal(s) for s in [schema,relation,source])+')')
    assert len(ddl)==1 and len(ddl[0])==1 and ddl[0][0],ddl
    execute('BEGIN; CREATE SCHEMA IF NOT EXISTS '+identifier(schema)+'; '+ddl[0][0]+'; COMMIT')

# These focused cases do not consume the original-schema TPC-DS fixtures.
# Unknown/manual cases retain the full fixture rather than silently losing inputs.
NATIVE_QUERY_CASES = ('native-query', 'native-query-scalars', 'native-query-joins', 'native-query-scopes', 'native-query-ordered-exists', 'native-query-windows', 'native-query-aggregates', 'native-query-grouping-sets', 'native-query-counts', 'native-query-aggregate-execution', 'native-query-range', 'native-query-parameters', 'native-query-types', 'native-query-type-values','native-query-type-sets','native-query-type-joins','native-query-type-scopes','native-query-type-wire', 'native-query-join-keys', 'native-query-join-trees', 'native-query-inner-join-lineage', 'native-query-set-operations', 'native-query-ordering', 'native-query-protocol', 'native-query-window-values')

SPARK_READ_CASES = ('spark-read', 'spark-aqe', 'spark-aqe-off', 'spark-aqe-coalesce-off', 'spark-ordered-region', 'spark-direct-join-aqe', 'spark-shared-shuffle', 'spark-shared-grouping', 'spark-shared-branches-recovery', 'spark-shared-branches-rejection', 'spark-shared-branches-install-abort', 'spark-shared-branches-install-cancel', 'spark-shared-branches-source-adoption-failure', 'spark-shared-branches-post-install-cancel', 'spark-shared-branches-result-retention', 'spark-shared-branches-aqe-off', 'spark-shared-branches-reuse-off', 'spark-shared-branches-result-read-loss', 'spark-shared-branches-sibling-forward', 'spark-shared-branches-sibling-reverse', 'spark-shared-branches')

FOCUSED_WITHOUT_TPCDS = frozenset({
    *SPARK_READ_CASES,
    'trace-contract', 'distributed-global-windows', 'partitioned-window', 'distributed-subqueries', 'distributed-set-ops', 'distributed-aggregates', 'distributed-generators','distributed-order','distributed-limit','distributed-topn',
    'native-query-ordering', 'native-query-protocol', 'native-query-window-values',
    'native-query-join-keys', 'native-query-join-trees', 'native-query-inner-join-lineage', 'native-query-set-operations',
    'physical-boundary-contracts', 'physical-computation-contracts', 'physical-closed-inputs', 'physical-cte-inputs', 'physical-chain-audit', 'physical-evaluation-demand', 'physical-shared-prefix-rows', 'physical-row-domains', 'physical-expression-keys', 'physical-input-reads', 'physical-order-demand', 'physical-result-contract', 'physical-multi-window', 'physical-hidden-order', 'physical-pipeline', 'physical-operators-first-batch', 'physical-combinations', 'physical-runtime-boundaries',
    'native-default', 'native-set-scope', 'native-analyzer', 'native-lifecycle', 'native-with-ties', 'native-sql-udf', 'native-query', 'native-values', 'native-relations', 'native-subqueries',
    'native-query-range', 'native-query-parameters', 'native-query-types', 'native-query-type-values','native-query-type-sets','native-query-type-joins','native-query-type-scopes','native-query-type-wire',
    'native-query-scalars', 'native-query-joins', 'native-query-scopes', 'native-query-ordered-exists', 'native-query-windows', 'native-query-aggregates', 'native-query-grouping-sets', 'native-query-counts', 'native-query-aggregate-execution',
    'network-frontend-boundaries', 'conditional-decimal-avg',
    'domain-adoption', 'statistics-contract', 'optimizer',
    'optimizer-next', 'optimizer-audit', 'physical-properties', 'boolean-exists',
    'compound-exists', 'comparison-exists', 'expression-exists',
    'aggregate-demand',
    'extension-assessment',
    'lazy-offset', 'window-values', 'window-frames', 'quantified-subquery',
    'fractional-ranking', 'lag-lead', 'window-initialization', 'calendar-expression',
    'window-prefix', 'sql-udf-contract', 'uuid', 'blob', 'timestamp', 'temporal',
    'integer-types', 'uint64-boundary', 'resident-lifecycle',
})

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('executable',type=Path);parser.add_argument('deps',type=Path);parser.add_argument('module',type=Path)
    parser.add_argument('--case',choices=['spark-read','spark-aqe','spark-aqe-off','spark-aqe-coalesce-off', 'spark-ordered-region', 'spark-direct-join-aqe', 'spark-shared-shuffle', 'spark-shared-grouping', 'spark-shared-branches-recovery', 'spark-shared-branches-rejection', 'spark-shared-branches-install-abort', 'spark-shared-branches-install-cancel', 'spark-shared-branches-source-adoption-failure', 'spark-shared-branches-post-install-cancel', 'spark-shared-branches-result-retention', 'spark-shared-branches-aqe-off', 'spark-shared-branches-reuse-off', 'spark-shared-branches-result-read-loss', 'spark-shared-branches-sibling-forward', 'spark-shared-branches-sibling-reverse', 'spark-shared-branches','distributed-global-windows','distributed-generators','distributed-order','distributed-limit','distributed-topn', 'distributed-aggregates', 'distributed-subqueries', 'distributed-set-ops', 'partitioned-window', 'native-query-ordering', 'native-query-protocol', 'native-query-window-values', 'native-query-join-keys', 'native-query-join-trees', 'native-query-inner-join-lineage', 'native-query-set-operations', 'native-query-range', 'native-query-parameters', 'native-query-types', 'native-query-type-values','native-query-type-sets','native-query-type-joins','native-query-type-scopes','native-query-type-wire', 'native-query-scalars', 'native-query-joins', 'native-query-scopes', 'native-query-ordered-exists', 'native-query-windows', 'native-query-aggregates', 'native-query-grouping-sets', 'native-query-counts', 'native-query-aggregate-execution', 'resident-windows', 'resident-relations', 'resident-values','resident-values-comparison','resident-values-conditional','resident-values-text','resident-values-numeric','resident-values-prepared', 'resident-aqe', 'resident-lifecycle', 'tpcds-local', 'tpcds-cardinality-audit', 'physical-boundary-contracts', 'physical-computation-contracts', 'physical-closed-inputs', 'physical-cte-inputs', 'physical-chain-audit', 'physical-evaluation-demand', 'physical-shared-prefix-rows', 'physical-row-domains', 'physical-expression-keys', 'physical-input-reads', 'physical-order-demand', 'physical-result-contract', 'physical-multi-window', 'physical-hidden-order', 'physical-runtime-boundaries', 'physical-combinations', 'physical-operators-first-batch', 'physical-pipeline', 'native-default', 'native-set-scope', 'native-analyzer', 'native-lifecycle', 'native-with-ties', 'native-sql-udf', 'native-generators', 'native-query', 'native-values', 'native-relations', 'native-subqueries', 'conditional-decimal-avg', 'network-frontend-boundaries', 'domain-adoption', 'optimizer-audit', 'statistics-contract', 'optimizer-next', 'optimizer', 'physical-properties', 'nested-distinct-hash', 'nested-slice-distinct', 'derived-slice-demand', 'cte-slice-demand', 'slice-combination-audit', 'parameter-acl', 'parameter-prefix', 'parameter-slice', 'constant-slice', 'parameter-slice-audit', 'global-aggregate-slice', 'correlated-slice', 'correlated-top-one', 'postgroup-quantified', 'grouped-distinct', 'mixed-distinct', 'distinct-quantified', 'distinct-scalar', 'distinct-scalar-audit', 'mixed-numeric-quantified', 'grouped-quantified', 'aggregate-quantified', 'aggregate-operand-quantified', 'simple-case-nested', 'conditional-nested-cardinality', 'grouped-nested-cardinality', 'implicit-partition-prefix', 'partition-window-prefix', 'filtered-window-aggregate', 'filtered-window-prefix', 'window-consumer-audit', 'typed-scalar', 'nested-scalar', 'correlated-quantified', 'closeout-audit', 'window-prefix', 'grouping-series', 'expression-exists', 'boolean-exists', 'compound-exists', 'comparison-exists', 'window-initialization', 'calendar-expression', 'aggregate-demand', 'extension-assessment', 'lazy-offset', 'window-values', 'window-frames', 'quantified-subquery', 'fractional-ranking', 'lag-lead', 'distinct-on', 'rank-frames', 'join-using', 'integer-types', 'uint64-boundary', 'temporal', 'timestamp', 'blob', 'uuid', 'shuffle', 'regression-means', 'regr-count', 'text-repeat', 'cte-inline', 'correlation', 'covariance', 'local-distinct', 'multi-group-partial', 'count-partial', 'window-multi-count', 'multi-count', 'duplicate-labels','trace-contract', 'count-arity-contract', 'computed-join', 'concat-ws', 'extrema', 'null-if', 'text-padding', 'boolean-tests', 'null-safe-equality', 'builtin-permissions', 'builtin-permission-probe', 'date-extract', 'top-k', 'statistical-aggregates', 'sql-udf-contract', 'boolean-aggregate', 'float32', 'smallint', 'numeric-functions', 'rows-frame', 'mixed-window', 'aggregate-filter', 'aggregate-distinct', 'text-functions', 'decimal-comparison', 'mark-subquery', 'scalar-subquery', 'grouping-sets', 'outer-joins', 'set-operations', 'window-aggregate', 'rank-window', 'cumulative-window'],help='focused operator integration; skips unrelated lifecycle scenarios')
    parser.add_argument('--aqe-fixture', type=Path, help='Test master for the shared Shuffle recovery case')
    parser.add_argument('--timing',action='store_true',default=os.environ.get('LEMO_RESIDENT_TIMING')=='1',help='write non-overlapping fixture/startup/scenario/cleanup timings')
    args=parser.parse_args();assert os.environ.get('LEMO_PRIVATE_PG_DEBUG')!='1';binary=args.executable.resolve();install=args.deps.resolve()/'install';module=args.module.resolve()
    rejection = args.case == 'spark-shared-branches-rejection'
    install_abort = args.case == 'spark-shared-branches-install-abort'
    install_cancel = args.case == 'spark-shared-branches-install-cancel'
    source_adoption_failure = args.case == 'spark-shared-branches-source-adoption-failure'
    post_install_cancel = args.case == 'spark-shared-branches-post-install-cancel'
    result_retention = args.case == 'spark-shared-branches-result-retention'
    result_read_loss = args.case == 'spark-shared-branches-result-read-loss'
    sibling_order = args.case in ('spark-shared-branches-sibling-forward', 'spark-shared-branches-sibling-reverse')
    direct_join = args.case == 'spark-direct-join-aqe'
    recovery = (direct_join or rejection or install_abort or install_cancel or source_adoption_failure or
                post_install_cancel or result_retention or
                result_read_loss or sibling_order or args.case == 'spark-shared-branches-recovery')
    assert recovery == bool(args.aqe_fixture)
    # These plans can exceed the default 500 ms synchronous ExplainPlan budget.
    # Preserve user overrides and each suite's total timeout.
    if args.case in SPARK_READ_CASES or args.case == 'native-query-grouping-sets':
        os.environ.setdefault('LEMO_PG_RPC_TIMEOUT_MS', '5000')
    # These scenarios assert advisory records; request them explicitly.
    if args.case in (None, 'resident-aqe', 'optimizer-next', 'uint64-boundary') or args.case in SPARK_READ_CASES:
        os.environ['LEMO_QUERY_TRACE_ENABLED']='1'
    if args.case == 'trace-contract':
        os.environ.pop('LEMO_QUERY_TRACE_ENABLED',None)
    if args.case == 'tpcds-cardinality-audit':
        dataset = Path(os.environ['LEMO_TPCDS_DATASET']).resolve()
        root = Path(tempfile.mkdtemp(prefix='tpcds-cardinality-', dir=ROOT/'runs'))
        records = []
        with duckdb.connect(str(dataset/'oracle.duckdb'), read_only=True) as oracle:
            # Count the selected LP's bags by frequencies, without writing their
            # expanded rows. These are diagnostics, never query rewrites.
            queries = {
                'q64_sales_rows': "SELECT count(*) FROM store_sales",
                'q64_fact_bound_demographics_before_inequality': "SELECT count(*) FROM store_sales ss JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN customer_demographics cd1 ON ss.ss_cdemo_sk=cd1.cd_demo_sk JOIN customer_demographics cd2 ON c.c_current_cdemo_sk=cd2.cd_demo_sk",
                'q64_fact_bound_demographics_after_inequality': "SELECT count(*) FROM store_sales ss JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN customer_demographics cd1 ON ss.ss_cdemo_sk=cd1.cd_demo_sk JOIN customer_demographics cd2 ON c.c_current_cdemo_sk=cd2.cd_demo_sk WHERE cd1.cd_marital_status<>cd2.cd_marital_status",
                'q72_filtered_sales': "SELECT count(*) FROM catalog_sales cs JOIN customer_demographics cd ON cs.cs_bill_cdemo_sk=cd.cd_demo_sk JOIN household_demographics hd ON cs.cs_bill_hdemo_sk=hd.hd_demo_sk WHERE cd.cd_marital_status='D' AND hd.hd_buy_potential='>10000'",
                'q72_sales_bound_dates_before_inequality': "SELECT count(*) FROM catalog_sales cs JOIN customer_demographics cd ON cs.cs_bill_cdemo_sk=cd.cd_demo_sk JOIN household_demographics hd ON cs.cs_bill_hdemo_sk=hd.hd_demo_sk JOIN date_dim d1 ON cs.cs_sold_date_sk=d1.d_date_sk JOIN date_dim d3 ON cs.cs_ship_date_sk=d3.d_date_sk WHERE cd.cd_marital_status='D' AND hd.hd_buy_potential='>10000' AND d1.d_year=1999",
                'q72_sales_bound_dates_after_inequality': "SELECT count(*) FROM catalog_sales cs JOIN customer_demographics cd ON cs.cs_bill_cdemo_sk=cd.cd_demo_sk JOIN household_demographics hd ON cs.cs_bill_hdemo_sk=hd.hd_demo_sk JOIN date_dim d1 ON cs.cs_sold_date_sk=d1.d_date_sk JOIN date_dim d3 ON cs.cs_ship_date_sk=d3.d_date_sk WHERE cd.cd_marital_status='D' AND hd.hd_buy_potential='>10000' AND d1.d_year=1999 AND d3.d_date>d1.d_date+5",
                'q72_inner_core_after_all_inner_conditions': "SELECT count(*) FROM catalog_sales cs JOIN inventory i ON cs.cs_item_sk=i.inv_item_sk JOIN warehouse w ON w.w_warehouse_sk=i.inv_warehouse_sk JOIN item it ON it.i_item_sk=cs.cs_item_sk JOIN customer_demographics cd ON cs.cs_bill_cdemo_sk=cd.cd_demo_sk JOIN household_demographics hd ON cs.cs_bill_hdemo_sk=hd.hd_demo_sk JOIN date_dim d1 ON cs.cs_sold_date_sk=d1.d_date_sk JOIN date_dim d2 ON i.inv_date_sk=d2.d_date_sk JOIN date_dim d3 ON cs.cs_ship_date_sk=d3.d_date_sk WHERE d1.d_week_seq=d2.d_week_seq AND i.inv_quantity_on_hand<cs.cs_quantity AND d3.d_date>d1.d_date+5 AND hd.hd_buy_potential='>10000' AND d1.d_year=1999 AND cd.cd_marital_status='D'",
                'q72_inventory_item_warehouse': "SELECT count(*) FROM inventory JOIN warehouse ON w_warehouse_sk=inv_warehouse_sk JOIN item ON i_item_sk=inv_item_sk",
                'q72_date_combinations': "SELECT count(*) FROM date_dim d1 JOIN date_dim d2 ON d1.d_week_seq=d2.d_week_seq JOIN date_dim d3 ON d1.d_date+5<d3.d_date WHERE d1.d_year=1999",
                'q72_after_inventory_date_join': """WITH future_dates AS (
                    SELECT d1.d_date_sk, count(*) n FROM date_dim d1 JOIN date_dim d3
                    ON d1.d_date+5<d3.d_date WHERE d1.d_year=1999 GROUP BY 1),
                    date_pairs AS (SELECT d2.d_date_sk, sum(f.n) n FROM date_dim d1
                    JOIN future_dates f ON f.d_date_sk=d1.d_date_sk
                    JOIN date_dim d2 ON d1.d_week_seq=d2.d_week_seq GROUP BY 1),
                    inventory_dates AS (SELECT inv_date_sk, count(*) n FROM inventory
                    JOIN warehouse ON w_warehouse_sk=inv_warehouse_sk
                    JOIN item ON i_item_sk=inv_item_sk GROUP BY 1)
                    SELECT sum(i.n*d.n) FROM inventory_dates i JOIN date_pairs d ON i.inv_date_sk=d.d_date_sk""",
            }
            for name, sql in queries.items():
                begin=time.monotonic();value=oracle.execute(sql).fetchone()[0]
                records.append({'name':name,'sql':sql,'rows':int(value),'seconds':time.monotonic()-begin})
                print(name+' rows='+str(value),flush=True)
        (root/'report.json').write_text(json.dumps(records,indent=2)+'\n')
        print('PASS read-only cardinality diagnostic '+str(root),flush=True)
        return
    if args.case == 'tpcds-local':
        from tpcds_baseline import DEFAULT_TIMEOUT_SECONDS

        root = Path(tempfile.mkdtemp(prefix='tpcds-local-', dir=ROOT/'runs'))
        print('artifacts='+str(root), flush=True)
        tpcds_aqe = os.environ.get('LEMO_TPCDS_AQE', 'on')
        assert tpcds_aqe in ('on', 'off'), 'LEMO_TPCDS_AQE must be on or off'
        command = [sys.executable, str(ROOT/'scripts/tpcds_baseline.py'),
                        '--binary', str(binary), '--module', str(module), '--deps', str(args.deps.resolve()),
                        '--dataset', os.environ.get('LEMO_TPCDS_DATASET', str(root/'dataset')), '--output', str(root/'observation'),
                        '--scale', '0.01', '--aqe', tpcds_aqe]
        if os.environ.get('LEMO_TPCDS_QUERIES'):
            command += ['--queries-dir', os.environ['LEMO_TPCDS_QUERIES']]
        for rule in filter(None, os.environ.get('LEMO_TPCDS_NATIVE_OPTIMIZER_RULES', '').split(',')):
            command += ['--native-optimizer-rule', rule]
        if os.environ.get('LEMO_TPCDS_TELEMETRY') == '1':
            command += ['--telemetry']
        diagnostic_timeout = os.environ.get('LEMO_TPCDS_DIAGNOSTIC_TIMEOUT_SECONDS')
        if diagnostic_timeout is not None:
            diagnostic_timeout = int(diagnostic_timeout)
            assert DEFAULT_TIMEOUT_SECONDS < diagnostic_timeout <= 3600, (
                f'diagnostic timeout must be in {DEFAULT_TIMEOUT_SECONDS + 1}..3600 seconds')
            command += ['--timeout', str(diagnostic_timeout), '--coordinator-timeout-ms', str(diagnostic_timeout * 1000)]
            print(f'DIAGNOSTIC extended timeout; does not satisfy the {DEFAULT_TIMEOUT_SECONDS}-second baseline', flush=True)
        selected = list(range(1,100))
        if os.environ.get('LEMO_TPCDS_QUERY_IDS'):
            selected = [int(value) for value in os.environ['LEMO_TPCDS_QUERY_IDS'].split(',')]
            assert selected and len(set(selected)) == len(selected) and all(1 <= value <= 99 for value in selected)
            for number in selected:
                command += ['--query', str(number)]
        subprocess.run(command, check=True)
        report = json.loads((root/'observation/report.json').read_text())
        assert report['status'] == 'completed' and [row['query'] for row in report['queries']] == selected, report['status']
        print('PASS TPC-DS observation complete: '+str(len(selected))+' queries (query failures are recorded, not passes)', flush=True)
        return
    root=Path(tempfile.mkdtemp(prefix='pg-resident-',dir=ROOT/'runs'));frontend=root/'frontend';sockets=Path(tempfile.mkdtemp(prefix='lemo-resident-'))
    print('artifacts='+str(root),flush=True)
    timing_enabled=args.timing;timing_case=args.case
    timing_started=time.perf_counter();timing_last=timing_started
    timing_current='data_preparation';timing_phases=[]
    def timing_phase(name):
        nonlocal timing_last,timing_current
        if not timing_enabled:return
        now=time.perf_counter()
        timing_phases.append({'phase':timing_current,'seconds':now-timing_last})
        timing_current=name;timing_last=now
    def timing_finish(body_ok,cleanup_ok):
        if not timing_enabled:return
        timing_phase('finished')
        totals={}
        for entry in timing_phases:
            name=entry['phase'];totals[name]=totals.get(name,0.0)+entry['seconds']
        report={'version':1,'case':timing_case,'body_ok':body_ok,'cleanup_ok':cleanup_ok,
                'total_seconds':sum(totals.values()),'phases':timing_phases,'seconds_by_phase':totals,
                'binary':str(binary),'module':str(module),'pg_install':str(install),
                'scope':'after artifact creation through cleanup; excludes imports and interpreter startup; scenario includes SQL, oracle checks, execution and case-specific preparation'}
        (root/'timing.json').write_text(json.dumps(report,indent=2)+'\n')
        print('TIMING resident '+json.dumps({'case':timing_case,**totals}),flush=True)
    children=[];logs=[];started=False;clients=[]
    completion_gate = None
    def run(argv):
        p=subprocess.run(list(map(str,argv)),capture_output=True,text=True,timeout=30)
        if p.returncode:raise RuntimeError(str(argv)+'\n'+p.stdout+p.stderr)
        return p.stdout
    def start(argv,label):
        path=root/(label+'.log');log=path.open('w');logs.append(log);p=subprocess.Popen(list(map(str,argv)),stdout=log,stderr=log,env=dict(os.environ,LEMO_WORKER_SLOTS='1'));children.append(p)
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            if p.poll() is not None:raise RuntimeError(path.read_text())
            for line in path.read_text().splitlines():
                if line.startswith(label.split('-')[0]+'='):return line.split()[0].split('=',1)[1]
            time.sleep(.02)
        raise RuntimeError('startup deadline '+str(path))
    try:
        file=root/'source.parquet';db=duckdb.connect();db.execute("COPY (SELECT i::BIGINT user_id, CASE WHEN i%7=0 THEN NULL ELSE i END::BIGINT amount FROM range(1000) t(i)) TO "+literal(file)+" (FORMAT PARQUET)")
        native_files={}
        if args.case in NATIVE_QUERY_CASES or args.case=='distributed-set-ops':
            native_files['native_values']=root/'native_values.parquet'
            db.execute("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,11),(NULL,30),(2,NULL),(-1,70),(99999,80)) t(user_id,amount)) TO "+literal(native_files['native_values'])+" (FORMAT PARQUET)")
        if args.case in NATIVE_QUERY_CASES:
            native_files.update({name:root/(name+'.parquet') for name in ['native_empty','native_hot','native_range_values']})
            db.execute("COPY (SELECT * FROM read_parquet("+literal(file)+") WHERE false) TO "+literal(native_files['native_empty'])+" (FORMAT PARQUET)")
            db.execute("COPY (SELECT 1::BIGINT user_id,i::BIGINT amount FROM range(10000) t(i)) TO "+literal(native_files['native_hot'])+" (FORMAT PARQUET)")
            db.execute("COPY (SELECT id::BIGINT AS id,g::BIGINT AS g,n::DECIMAL(12,3) AS n,n::FLOAT AS r,d::DATE AS d,t::TIME AS t,ts::TIMESTAMP AS ts,tz::TIMESTAMPTZ AS tz FROM (VALUES (1,1,'0.125','2024-01-31','23:30:00','2024-01-31 23:30:00','2024-01-31 23:30:00+00'),(2,1,'1.500','2024-02-29','00:30:00','2024-02-29 00:30:00','2024-02-29 00:30:00+00'),(3,1,'1.500','2024-02-29','00:30:00','2024-02-29 00:30:00','2024-02-29 00:30:00+00'),(4,2,'3.125','2024-03-01','12:00:00','2024-03-01 12:00:00','2024-03-01 12:00:00+00'),(5,2,NULL,NULL,NULL,NULL,NULL),(6,NULL,'4.000','2024-03-31','23:59:59','2024-03-31 23:59:59','2024-03-31 23:59:59+00')) v(id,g,n,d,t,ts,tz)) TO "+literal(native_files['native_range_values'])+" (FORMAT PARQUET)")
        typed=root/'typed.parquet';db.execute("COPY (SELECT i::INTEGER AS id, (i*10)::BIGINT AS amount,CASE WHEN i%5=0 THEN NULL ELSE '你好' END::VARCHAR AS label,CASE WHEN i%7=0 THEN NULL ELSE i%2=0 END::BOOLEAN AS active, DATE '2026-10-23' AS day FROM range(23) t(i)) TO "+literal(typed)+" (FORMAT PARQUET)")
        if args.case == 'native-query-window-values':
            range_edge = root / 'native_window_range_edge.parquet'
            db.execute("COPY (SELECT * FROM (VALUES (1::BIGINT,'-9223372036854775808'::BIGINT),"
                       "(2,120),(NULL,130)) t(user_id,amount)) TO " + literal(range_edge) + " (FORMAT PARQUET)")
            native_files['native_window_range_edge'] = range_edge
        money=root/'money.parquet'
        db.execute('CREATE TABLE money(id BIGINT,price DECIMAL(18,2),wide DECIMAL(38,0),fraction DECIMAL(38,38))')
        maximum='9'*38;small='0.'+'0'*37+'1'
        db.execute("INSERT INTO money VALUES (1,12.34,?,?),(2,-0.01,?,?),(3,NULL,NULL,NULL)",
                   [maximum,small,'-'+maximum,'-'+small])
        db.execute('COPY money TO '+literal(money)+' (FORMAT PARQUET)')
        pin=json.loads((ROOT/'scripts/tpcds/query-manifest.json').read_text())
        q96_path=ROOT/'scripts/tpcds/queries/q96.sql'
        assert hashlib.sha256(q96_path.read_bytes()).hexdigest()==pin['query_sha256']['q96.sql']
        extra_tables=[]
        if args.case not in FOCUSED_WITHOUT_TPCDS:
            extra_tables=['store_sales','household_demographics','time_dim','store','date_dim','item','customer','customer_address','web_sales','catalog_sales','web_returns','catalog_returns','store_returns']
            for name in extra_tables:
                fields=pin['schemas'][name]
                db.execute('CREATE TABLE '+name+'('+','.join('"'+f['name']+'" '+f['type'] for f in fields)+')')
            db.execute("INSERT INTO time_dim(t_time_sk,t_hour,t_minute) VALUES (100,20,30),(101,20,29)")
            db.execute("INSERT INTO household_demographics(hd_demo_sk,hd_dep_count) VALUES (200,7),(201,6)")
            db.execute("INSERT INTO store(s_store_sk,s_store_name) VALUES (300,'ese'),(301,'other')")
            db.execute("INSERT INTO store_sales(ss_sold_time_sk,ss_hdemo_sk,ss_store_sk) VALUES (100,200,300),(100,200,300),(101,200,300),(100,201,300),(100,200,301),(NULL,200,300)")
            # Additional original-schema rows exercise Q19 without changing the
            # pinned Q96 matches (new sales have no sold-time reference).
            db.execute("UPDATE store SET s_zip='99999'")
            db.execute("INSERT INTO date_dim(d_date_sk,d_moy,d_year) VALUES (1000,11,1998)")
            db.execute("INSERT INTO item(i_item_sk,i_manager_id,i_brand_id,i_brand,i_manufact_id,i_manufact) VALUES (1001,8,42,'brand',43,'maker')")
            db.execute("INSERT INTO customer(c_customer_sk,c_current_addr_sk) VALUES (3000,2000),(3001,2001),(3002,2002)")
            db.execute("INSERT INTO customer_address(ca_address_sk,ca_zip) VALUES (2000,'11111a'),(2000,'11111b'),(2001,'99999same'),(2002,NULL)")
            db.execute("INSERT INTO store_sales(ss_sold_date_sk,ss_item_sk,ss_customer_sk,ss_store_sk,ss_ext_sales_price) VALUES (1000,1001,3000,300,12.34),(1000,1001,3000,300,12.34),(1000,1001,3001,300,2.00),(1000,1001,3002,300,3.00)")
            # Original Q71 types/SQL, with duplicate and NULL sales across channels.
            db.execute("INSERT INTO date_dim(d_date_sk,d_moy,d_year) VALUES (1002,11,1999)")
            db.execute("INSERT INTO time_dim(t_time_sk,t_hour,t_minute,t_meal_time) VALUES (102,8,15,'breakfast')")
            db.execute("INSERT INTO item(i_item_sk,i_manager_id,i_brand_id,i_brand) VALUES (1002,1,51,'union_brand')")
            db.execute("INSERT INTO web_sales(ws_sold_date_sk,ws_item_sk,ws_sold_time_sk,ws_ext_sales_price) VALUES (1002,1002,102,10.25),(1002,1002,102,10.25),(1002,1002,102,NULL)")
            db.execute("INSERT INTO catalog_sales(cs_sold_date_sk,cs_item_sk,cs_sold_time_sk,cs_ext_sales_price) VALUES (1002,1002,102,20.50)")
            db.execute("INSERT INTO store_sales(ss_sold_date_sk,ss_item_sk,ss_sold_time_sk,ss_ext_sales_price) VALUES (1002,1002,102,1.25)")
            # Nonempty original Q12 rows retain every pinned source column type.
            db.execute("INSERT INTO date_dim(d_date_sk,d_date) VALUES (1003,DATE '1999-03-01')")
            db.execute("INSERT INTO item(i_item_sk,i_item_id,i_item_desc,i_category,i_class,i_current_price) VALUES (1003,'win1','one','Books','class',12.34),(1004,'win2','two','Books','class',23.45)")
            db.execute("INSERT INTO web_sales(ws_sold_date_sk,ws_item_sk,ws_ext_sales_price) VALUES (1003,1003,10.00),(1003,1003,10.00),(1003,1004,5.00),(1003,1004,NULL)")
            # Nonempty original Q63: monthly 10/20/90/NULL -> AVG 40, NULL ignored.
            db.execute("INSERT INTO date_dim(d_date_sk,d_month_seq,d_moy,d_qoy,d_year) VALUES (1005,1200,1,1,1999),(1006,1201,2,2,1999),(1007,1202,3,3,1999),(1008,1203,4,4,1999)")
            db.execute("INSERT INTO item(i_item_sk,i_manager_id,i_manufact_id,i_category,i_class,i_brand) VALUES (1005,9,77,'Books','personal','scholaramalgamalg #14')")
            db.execute("INSERT INTO store_sales(ss_sold_date_sk,ss_item_sk,ss_store_sk,ss_sales_price) VALUES (1005,1005,300,10.00),(1006,1005,300,20.00),(1007,1005,300,90.00),(1008,1005,300,NULL)")
            # Original Q49 types and SQL: opposite peer groups in two rankings.
            db.execute("INSERT INTO date_dim(d_date_sk,d_year,d_moy) VALUES (1010,2001,12)")
            for prefix,returns,rprefix,ordercol,amountcol in [('ws','web_returns','wr','order_number','return_amt'),('cs','catalog_returns','cr','order_number','return_amount'),('ss','store_returns','sr','ticket_number','return_amt')]:
                sales={'ws':'web_sales','cs':'catalog_sales','ss':'store_sales'}[prefix]
                for i,quantity,amount in [(1,10,20000),(2,10,30000),(3,30,20000)]:
                    db.execute('INSERT INTO '+sales+'('+prefix+'_item_sk,'+prefix+'_'+ordercol+','+prefix+'_sold_date_sk,'+prefix+'_quantity,'+prefix+'_net_paid,'+prefix+'_net_profit) VALUES (?,?,?,?,?,?)',[5000+i,6000+i,1010,100,50000,2])
                    db.execute('INSERT INTO '+returns+'('+rprefix+'_item_sk,'+rprefix+'_'+ordercol+','+rprefix+'_return_quantity,'+rprefix+'_'+amountcol+') VALUES (?,?,?,?)',[5000+i,6000+i,quantity,amount])
            # Original Q51: two dates where web running sales exceed store; a later
            # store-only day exercises FULL JOIN NULL extension and running MAX fill.
            db.execute("UPDATE date_dim SET d_date=DATE '1999-01-01'+CAST(d_date_sk-1005 AS INTEGER) WHERE d_date_sk BETWEEN 1005 AND 1008")
            db.execute("INSERT INTO web_sales(ws_sold_date_sk,ws_item_sk,ws_sales_price) VALUES (1005,1005,15.00),(1006,1005,70.00),(1006,NULL,999.00)")

            # Nonempty original Q32/Q92: 10/20/90/NULL -> mean 40, threshold 52.
            db.execute("INSERT INTO date_dim(d_date_sk,d_date) VALUES (1020,DATE '2000-02-01')")
            db.execute("INSERT INTO item(i_item_sk,i_manufact_id) VALUES (1020,977),(1021,350)")
            db.execute("INSERT INTO catalog_sales(cs_item_sk,cs_sold_date_sk,cs_ext_discount_amt) VALUES (1020,1020,10.00),(1020,1020,20.00),(1020,1020,90.00),(1020,1020,NULL)")
            db.execute("INSERT INTO web_sales(ws_item_sk,ws_sold_date_sk,ws_ext_discount_amt) VALUES (1021,1020,10.00),(1021,1020,20.00),(1021,1020,90.00),(1021,1020,NULL)")
            # Original Q45: one IN match, one OR match, and an UNKNOWN rejected row.
            db.execute("INSERT INTO date_dim(d_date_sk,d_qoy,d_year) VALUES (1030,2,2001)")
            db.execute("INSERT INTO item(i_item_sk,i_item_id) VALUES (2,'mark-in'),(3,NULL),(1030,'mark-out')")
            db.execute("INSERT INTO customer_address(ca_address_sk,ca_zip,ca_city) VALUES (1030,'00000','alpha'),(1031,'85669','beta')")
            db.execute("INSERT INTO customer(c_customer_sk,c_current_addr_sk) VALUES (1030,1030),(1031,1031)")
            db.execute("INSERT INTO web_sales(ws_item_sk,ws_bill_customer_sk,ws_sold_date_sk,ws_sales_price) VALUES (2,1030,1030,10.00),(1030,1031,1030,20.00),(1030,1030,1030,30.00)")
            # Original Q58: exact source decimals, one common week and nonempty item.
            db.execute("INSERT INTO date_dim(d_date_sk,d_date,d_week_seq) VALUES (1040,DATE '2000-01-03',100)")
            db.execute("INSERT INTO item(i_item_sk,i_item_id) VALUES (1040,'comparison')")
            db.execute("INSERT INTO store_sales(ss_item_sk,ss_sold_date_sk,ss_ext_sales_price) VALUES (1040,1040,100.00)")
            db.execute("INSERT INTO catalog_sales(cs_item_sk,cs_sold_date_sk,cs_ext_sales_price) VALUES (1040,1040,100.00)")
            db.execute("INSERT INTO web_sales(ws_item_sk,ws_sold_date_sk,ws_ext_sales_price) VALUES (1040,1040,100.00)")
        floating_file=root/'floating.parquet'
        db.execute('CREATE TABLE floating AS SELECT v AS value FROM (VALUES (1.5::DOUBLE),(-2.5::DOUBLE),(NULL::DOUBLE)) t(v)')
        db.execute('COPY floating TO '+literal(floating_file)+' (FORMAT PARQUET)')
        small_file=root/'small_numbers.parquet'
        db.execute('CREATE TABLE small_numbers AS SELECT id::INTEGER AS id,v::SMALLINT AS value FROM (VALUES (0,-32768),(1,32767),(2,1),(3,1),(4,0),(5,-1),(6,NULL),(7,2),(8,32767)) t(id,v)')
        db.execute('COPY small_numbers TO '+literal(small_file)+' (FORMAT PARQUET)')
        real_file=root/'real_numbers.parquet'
        db.execute('CREATE TABLE real_numbers(id INTEGER,value FLOAT)')
        real_values=[-2.5,1.5,1.5,0.0,-0.0,16777216.0,None,struct.unpack('!f',bytes.fromhex('00000001'))[0],0.1,struct.unpack('!f',bytes.fromhex('7f7fffff'))[0],float('nan'),float('inf'),float('-inf')]
        db.executemany('INSERT INTO real_numbers VALUES (?,?)',list(enumerate(real_values)))
        db.execute('COPY real_numbers TO '+literal(real_file)+' (FORMAT PARQUET)')
        dates_file=root/'date_values.parquet';date_inf_file=root/'date_infinite.parquet'
        db.execute("CREATE TABLE date_values AS SELECT id::INTEGER AS id,d::DATE AS day FROM (VALUES (0,'0001-01-01'),(1,'1582-10-15'),(2,'1900-02-28'),(3,'1900-03-01'),(4,'2000-02-29'),(5,'2015-12-31'),(6,'2016-01-01'),(7,'2016-01-04'),(8,'2019-12-30'),(9,'2020-12-31'),(10,'2021-01-01'),(11,'2024-02-29'),(12,'9999-12-31'),(13,NULL),(14,'2024-02-29')) t(id,d)")
        db.execute('COPY date_values TO '+literal(dates_file)+' (FORMAT PARQUET)')
        db.execute("COPY (SELECT id::INTEGER id,d::DATE AS day FROM (VALUES (0,'2024-01-01'),(1,'infinity'),(2,'-infinity'),(3,NULL),(4,'0001-01-01 (BC)'),(5,'-0001-12-31')) t(id,d)) TO "+literal(date_inf_file)+" (FORMAT PARQUET)")
        money_overflow=root/'money-overflow.parquet'
        db.execute('COPY (SELECT * FROM money WHERE id=1 UNION ALL SELECT * FROM money WHERE id=1) TO '+literal(money_overflow)+' (FORMAT PARQUET)')
        if args.case=='uint64-boundary':
            integer_fixtures = ROOT/'modules/query/native_planning/tests/fixtures'
            uint64_parts = [root/f'uint64-boundary-{part}.parquet' for part in range(3)]
            for index, part in enumerate(uint64_parts):
                fixture = 'uint64_compatible.parquet' if index == 0 else 'uint64_modern_only.parquet'
                shutil.copyfile(integer_fixtures/fixture, part)
            unsigned_rejection_path = root/'uint64-rejection.parquet'
            shutil.copyfile(integer_fixtures/'int64_signed.parquet', unsigned_rejection_path)
        if args.case=='integer-types':
            integer_files={}
            integer_types={'tinyint':('smallint',21,-128,127),'utinyint':('smallint',21,0,255),'usmallint':('integer',23,0,65535),'uinteger':('bigint',20,0,4294967295),'ubigint':('numeric(20,0)',1700,0,18446744073709551615)}
            for typ,(_,_,low,high) in integer_types.items():
                name=typ+'_values';path=root/(name+'.parquet');integer_files[name]=path
                db.execute('CREATE TABLE '+name+'(id INTEGER,value '+typ+')')
                values=[str(low),str(high),str(high-1),str(high-2),'1','1',None,'0']
                db.executemany('INSERT INTO '+name+' VALUES (?,?::'+typ+')',list(enumerate(values)))
                db.execute('COPY '+name+' TO '+literal(path)+' (FORMAT PARQUET)')
        if args.case=='temporal':
            temporal_files={}
            temporal_values={
                'time':['00:00:00','00:00:00.000001','23:59:59.999999','24:00:00',None,'12:34:56.123456','12:34:56.123456'],
                'timestamptz':['2000-01-01 01:00:00.000001+01','1999-12-31 19:00:00.000001-05','1970-01-01 00:00:00+00',None,'infinity','-infinity','2024-11-03 01:30:00-04','2024-11-03 01:30:00-05','0001-01-01 (BC) 00:00:00.000001+00']}
            for typ,values in temporal_values.items():
                name=typ+'_values';path=root/(name+'.parquet');temporal_files[name]=path
                db.execute('CREATE TABLE '+name+'(id INTEGER,value '+typ+')')
                db.executemany('INSERT INTO '+name+' VALUES (?,?::'+typ+')',list(enumerate(values)))
                db.execute('COPY '+name+' TO '+literal(path)+' (FORMAT PARQUET)')
        if args.case=='timestamp':
            timestamp_file=root/'timestamp_values.parquet'
            timestamp_values=['1970-01-01 00:00:00.000001','1969-12-31 23:59:59.999999','2000-02-29 12:34:56.123456','2000-02-29 12:34:56.123456',None,'infinity','-infinity','0001-01-01 (BC) 01:02:03.000004','10000-01-01 00:00:00']
            db.execute('CREATE TABLE timestamp_values(id INTEGER,value TIMESTAMP)')
            db.executemany('INSERT INTO timestamp_values VALUES (?,?::TIMESTAMP)',list(enumerate(timestamp_values)))
            db.execute('COPY timestamp_values TO '+literal(timestamp_file)+' (FORMAT PARQUET)')
        if args.case=='uuid':
            uuid_file=root/'uuid_values.parquet'
            db.execute("CREATE TABLE uuid_values AS SELECT id::INTEGER AS id,v::UUID AS value FROM (VALUES (0,'00000000-0000-0000-0000-000000000000'),(1,'7fffffff-ffff-ffff-ffff-ffffffffffff'),(2,'80000000-0000-0000-0000-000000000000'),(3,'ffffffff-ffff-ffff-ffff-ffffffffffff'),(4,NULL),(5,'80000000-0000-0000-0000-000000000000'),(6,'00000000-0000-0000-0000-000000000001')) t(id,v)")
            db.execute('COPY uuid_values TO '+literal(uuid_file)+' (FORMAT PARQUET)')
        if args.case=='blob':
            blob_file=root/'blob_values.parquet'
            db.execute('CREATE TABLE blob_values(id INTEGER,value BLOB)')
            blob_values=[b'',b'\x00',bytes([0,1,92,128,255]),b'\x80',b'\xff',None,b'',b'abc',b'abc\x00',bytes(range(256))]
            db.executemany('INSERT INTO blob_values VALUES (?,?)',list(enumerate(blob_values)))
            db.execute('COPY blob_values TO '+literal(blob_file)+' (FORMAT PARQUET)')
        if args.case in ('lag-lead','window-values'):
            # Cover the main types added after the original operator branch.
            lag_types={'uuid':"md5(i::VARCHAR)::UUID",'blob':"from_hex(lpad(hex(i),8,'0'))",
                       'timestamp':"make_timestamp(i::BIGINT)",'time':"'12:00:00'::TIME",
                       'timestamptz':"to_timestamp(i/8.0)",
                       'tinyint':"(i-4)::TINYINT",'utinyint':"i::UTINYINT",'usmallint':"(65535-i)::USMALLINT",
                       'uinteger':"(4294967295-i)::UINTEGER",'ubigint':"(18446744073709551615::UBIGINT-i::UBIGINT)"}
            if args.case=='window-values':lag_types['double']='i/8.0'
            for name,value in lag_types.items():
                table='lag_'+name
                db.execute('CREATE TABLE '+table+' AS SELECT i::INTEGER id,CASE WHEN i=3 THEN NULL ELSE '+value+' END AS value FROM range(8) t(i)')
                extra_tables.append(table)
        using_files={}
        if args.case=='conditional-decimal-avg':
            decimal_types=[(4,2),(5,2),(7,2),(9,9),(18,0),(18,18),(19,2),(38,0)]
            db.execute('CREATE TABLE demand_avg(id INTEGER,'+','.join(
                'd'+str(p)+'_'+str(s)+' DECIMAL('+str(p)+','+str(s)+')' for p,s in decimal_types)+')')
            for row,sign in [(0,1),(1,-1),(2,None),(3,0)]:
                values=[None if sign is None else '0' if sign==0 else
                        ('-' if sign<0 else '')+('9'*(p-s) or '0')+('.'+'9'*s if s else '')
                        for p,s in decimal_types]
                db.execute('INSERT INTO demand_avg VALUES ('+','.join('?' for _ in range(1+len(values)))+')',[row]+values)
            extra_tables.append('demand_avg')
        if args.case in (None,'join-using','distinct-on'):
            db.execute("CREATE TABLE using_left(k INTEGER,tag VARCHAR,l BIGINT)")
            db.execute("INSERT INTO using_left VALUES (1,'a',10),(1,'a',10),(2,NULL,20),(NULL,'n',30),(4,'d',40),(6,'z',60)")
            db.execute("CREATE TABLE using_right(k BIGINT,tag VARCHAR,r BIGINT)")
            db.execute("INSERT INTO using_right VALUES (1,'a',100),(1,'a',101),(2,NULL,200),(NULL,'n',300),(3,'c',300),(6,'other',600)")
            db.execute("CREATE TABLE using_third(k INTEGER,x BIGINT)")
            db.execute("INSERT INTO using_third VALUES (1,7),(3,8),(5,9),(NULL,10)")
            for name in ('using_left','using_right','using_third'):
                using_files[name]=root/(name+'.parquet')
                db.execute('COPY '+name+' TO '+literal(using_files[name])+' (FORMAT PARQUET)')
        statistics_tables=[]
        if args.case in (None,'statistics-contract'):
            import pyarrow as pa
            import pyarrow.parquet as pq
            values=pa.table({'k':pa.array([1,2,None,4],type=pa.int64()),'s':['a',None,'bbbb','c']})
            for name,enabled in (('footer_complete',True),('footer_missing',False)):
                path=root/(name+'.parquet');pq.write_table(values,path,write_statistics=enabled,row_group_size=2)
                statistics_tables.append((name,path))
        optimizer_tables=[]
        if args.case in (None,'optimizer-next'):
            for index,rows in enumerate((1000,10,100,20),1):
                name='join_order_'+str(index);path=root/(name+'.parquet')
                db.execute('COPY (SELECT (i%10)::BIGINT k,CASE WHEN i%7=0 THEN NULL ELSE (i%3)::BIGINT END v FROM range('+str(rows)+') t(i)) TO '+literal(path)+' (FORMAT PARQUET)')
                optimizer_tables.append((name,path))
            optimizer_inputs = {
                'cost_fact': 'SELECT i%128 AS a, (i/7)::BIGINT%128 AS b FROM range(6000) t(i)',
                'cost_dim': 'SELECT i AS k, i%5 AS s FROM range(128) t(i)',
                'cost_wide_dim': 'SELECT i%2048 AS k, CASE WHEN i%13=0 THEN NULL ELSE i%5 END AS s FROM range(4096) t(i)',
                'state_fact': 'SELECT i%1000 AS k, CASE WHEN i%11=0 THEN NULL ELSE (i*17)%100 END AS v FROM range(100000) t(i)',
                'state_dim': 'SELECT i AS k, i%7 AS g1, i%11 AS g2, i%13 AS g3, i%17 AS g4 FROM range(1000) t(i)',
            }
            for name, source_sql in optimizer_inputs.items():
                path = root / (name + '.parquet')
                db.execute('COPY (' + source_sql + ') TO ' + literal(path) + ' (FORMAT PARQUET)')
                optimizer_tables.append((name, path))
        if args.case=='optimizer-audit':
            path=root/'audit_values.parquet'
            db.execute("COPY (SELECT i::BIGINT id,CASE WHEN i<900 THEN 0 ELSE 1+i%10 END::BIGINT k,CASE WHEN i<900 THEN 0 ELSE 1+i%10 END::BIGINT g,CASE WHEN i%5=0 THEN NULL ELSE i END::BIGINT nullable,CASE WHEN i%2=0 THEN 'x' ELSE 'yy' END::VARCHAR AS label FROM range(1000) t(i)) TO "+literal(path)+" (FORMAT PARQUET)")
            optimizer_tables.append(('audit_values',path))
        master_args=[binary,'master','127.0.0.1:0',root/'master','--shared-table','orders='+str(file),'--shared-table','items='+str(typed),'--shared-table','money='+str(money),'--shared-table','money_overflow='+str(money_overflow),'--frontend-role',getpass.getuser(),'--frontend-role','lemo_reader','--frontend-role','native_window_reader','--frontend-role','lemo_generator_reader','--consumer-lease-ms','2500']
        if args.case == 'extension-assessment':
            master_args.extend(['--frontend-role', 'lemo_lateral_reader'])
        spark_source_files=[]
        if args.case in SPARK_READ_CASES:
            first=root/'spark-read-first.parquet';second=root/'spark-read-second.parquet'
            db.execute("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,11),(NULL,30),(2,NULL)) t(user_id,amount)) TO "+literal(first)+" (FORMAT PARQUET)")
            db.execute("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(3,NULL)) t(user_id,amount)) TO "+literal(second)+" (FORMAT PARQUET)")
            spark_source_files=[first,second,first]  # Three fixed occurrences, including a repeated real file.
            master_args[master_args.index('orders='+str(file))]='orders='+str(first)
            for part in spark_source_files[1:]:master_args.extend(['--shared-table','orders='+str(part)])
            if args.case == 'spark-shared-grouping':
                master_args.extend(['--query-exchange-reuse-enabled','on'])
            if args.case == 'spark-shared-branches-reuse-off':
                master_args.extend(['--query-exchange-reuse-enabled','off', '--query-aqe-enabled','on'])
            if args.case in ('spark-aqe-off', 'spark-shared-branches-aqe-off'):
                master_args.extend(['--query-aqe-enabled','off'])
            if args.case=='spark-aqe-coalesce-off':master_args.extend(['--query-aqe-rule','coalesce=off'])
        if args.case in ('distributed-global-windows','distributed-aggregates','distributed-topn','distributed-generators','distributed-order','distributed-limit'):
            parts=[]
            for bucket in range(3):
                part=root/('items-map-'+str(bucket)+'.parquet')
                db.execute('COPY (SELECT * FROM read_parquet('+literal(typed)+') WHERE id%3='+str(bucket)+') TO '+literal(part)+' (FORMAT PARQUET)')
                parts.append(part)
            # Same fixed relation and row bag, separate real map input files.
            master_args[master_args.index('items='+str(typed))]='items='+str(parts[0])
            for part in parts[1:]:master_args.extend(['--shared-table','items='+str(part)])

        if args.case in ('native-query-ordering', 'native-query-window-values'):
            for partition in range(2):
                part = root / f'window-cte-{partition}.parquet'
                db.execute('COPY (SELECT * FROM read_parquet(' + literal(typed) + ') WHERE id%2=' +
                           str(partition) + ') TO ' + literal(part) + ' (FORMAT PARQUET)')
                master_args.extend(['--shared-table', 'window_cte_split=' + str(part)])
        master_args.extend(['--shared-table','floating='+str(floating_file),'--shared-table','small_numbers='+str(small_file),'--shared-table','real_numbers='+str(real_file),'--shared-table','date_values='+str(dates_file),'--shared-table','date_infinite='+str(date_inf_file)])
        for name,path in statistics_tables:master_args.extend(['--shared-table',name+'='+str(path)])
        for name,path in optimizer_tables:master_args.extend(['--shared-table',name+'='+str(path)])
        if args.case=='integer-types':
            for name,path in integer_files.items():master_args.extend(['--shared-table',name+'='+str(path)])
        if args.case=='uint64-boundary':
            for path in uint64_parts:
                master_args.extend(['--shared-table', 'uint64_boundary='+str(path)])
            master_args.extend(['--shared-table', 'uint64_rejection='+str(unsigned_rejection_path),
                                '--query-aqe-enabled', 'off', '--join-strategy', 'shuffle'])
        if args.case=='temporal':
            for name,path in temporal_files.items():master_args.extend(['--shared-table',name+'='+str(path)])
        if args.case=='timestamp':master_args.extend(['--shared-table','timestamp_values='+str(timestamp_file)])
        if args.case=='blob':master_args.extend(['--shared-table','blob_values='+str(blob_file)])
        if args.case=='uuid':master_args.extend(['--shared-table','uuid_values='+str(uuid_file)])
        for name in extra_tables:
            path=root/(name+'.parquet');db.execute('COPY '+name+' TO '+literal(path)+' (FORMAT PARQUET)')
            master_args.extend(['--shared-table',name+'='+str(path)])
        for name,path in using_files.items():master_args.extend(['--shared-table',name+'='+str(path)])
        if args.case=='optimizer':master_args.extend(['--native-optimizer-rule','join-order=on'])
        if args.case=='optimizer-next':master_args.extend(['--native-optimizer-rule','join-order=on'])
        if args.case=='physical-input-reads':master_args.extend(['--join-strategy','broadcast-right'])
        for name,path in native_files.items():master_args.extend(['--shared-table',name+'='+str(path)])
        # The lifecycle/AQE checks need a Shuffle -> broadcast transition.
        # The focused relations fixture checks SQL results under the default
        # strategy, including source-free set operations that need no Shuffle.
        if args.case in (None,'resident-lifecycle','resident-windows','resident-aqe'):
            master_args.extend(['--join-strategy','shuffle'])
        (root/'fixture-manifest.json').write_text(json.dumps({
            'case':args.case, 'tpcds_fixtures':args.case not in FOCUSED_WITHOUT_TPCDS,
            'common_checks_owner':'pg_resident', 'common_checks_executed':args.case is None,
            'tables':[str(master_args[i+1]).split('=',1)[0] for i,arg in enumerate(master_args) if arg=='--shared-table'],
        },indent=2)+'\n')
        timing_phase('coordinator_start')
        if recovery:
            if result_read_loss:
                os.environ['LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY'] = str(root / 'result-diagnostics')
            os.environ.update(LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES='0',
                              LEMO_WORKER_SHUFFLE_STORAGE_MODE='direct',
                              LEMO_WORKER_SHUFFLE_BUFFERING_MODE='immediate')
            endpoint = start([args.aqe_fixture.resolve(), '--pg-shared-graph-rejection' if rejection
                              else '--pg-shared-graph-install-abort' if install_abort
                              else '--pg-shared-graph-install-cancel' if install_cancel
                              else '--pg-shared-graph-source-adoption-failure' if source_adoption_failure
                              else '--pg-shared-graph-post-install-cancel' if post_install_cancel
                              else '--pg-shared-graph-result-retention' if result_retention
                              else '--pg-shared-graph-result-read-loss' if result_read_loss
                              else '--pg-shared-graph-sibling-order' if sibling_order
                              else '--pg-direct-join-aqe' if direct_join
                              else '--pg-shared-graph-recovery', root,
                              *spark_source_files], 'coordinator')
        else:
            endpoint=start(master_args,'coordinator')
        master_process=children[-1]
        timing_phase('worker_start')
        registration_endpoint = endpoint
        if post_install_cancel or sibling_order:
            from pg_spark_aqe import LateCompletionGate
            delayed_branch = (1 if args.case.endswith('-forward') else 0) if sibling_order else None
            completion_gate = LateCompletionGate(endpoint, root, delayed_branch)
            registration_endpoint = completion_gate.proxy.endpoint
        worker_endpoint=start([binary,'worker',registration_endpoint,'127.0.0.1:0',root/'worker'],'worker');worker_process=children[-1]
        worker_processes=[worker_process]
        if args.case in SPARK_READ_CASES or args.case in NATIVE_QUERY_CASES or args.case in ('physical-boundary-contracts', 'physical-computation-contracts','physical-closed-inputs','physical-row-domains','physical-expression-keys','physical-input-reads','physical-order-demand','physical-result-contract','physical-multi-window','physical-hidden-order','physical-combinations','physical-operators-first-batch','physical-pipeline','native-query','native-values','native-relations','native-subqueries'):
            start([binary,'worker',registration_endpoint,'127.0.0.1:0',root/'native-worker'],'worker-native')
            worker_processes.append(children[-1])
        timing_phase('frontend_init')
        password=root/'password';password.write_text('resident-test-password\n');password.chmod(0o600)
        run([binary,'frontend','pg','init',frontend,'--deps',args.deps,'--module',module,'--master',endpoint,'--port','55439','--socket-dir',sockets,'--listen','','--password-file',password,'--auth-local','trust'])
        timing_phase('frontend_start_bootstrap')
        run([binary,'frontend','pg','start',frontend]);started=True
        timing_phase('source_binding')
        postmaster=(frontend/'data/postmaster.pid').read_text().splitlines()[0]
        client=Client(sockets/'.s.PGSQL.55439');clients.append(client)
        oracle_prepared={}
        def query(sql):
            rows,errors,desc,_=client.query(sql)
            if errors:raise AssertionError((sql,errors,(frontend/'postgres.log').read_text()))
            definition=prepared_definition(sql)
            if definition is not None:
                name,types,body=definition;oracle_prepared[name]=(types,body)
            return rows
        # Canonical names use one native PG GUC stack, including subtransaction restoration.
        initial=query('SHOW lemo.query_partitions')
        query('BEGIN; SET LOCAL lemo.query_partitions=7; SAVEPOINT parameters; SET LOCAL lemo.query_partitions=9')
        assert query('SHOW lemo.query_partitions')==[['9']]
        query('ROLLBACK TO SAVEPOINT parameters')
        assert query('SHOW lemo.query_partitions')==[['7']]
        query('ROLLBACK')
        assert query('SHOW lemo.query_partitions')==initial
        query('SET SESSION lemo.query_partitions=6')
        assert query('SHOW lemo.query_partitions')==[['6']]
        query('BEGIN; SET LOCAL lemo.query_partitions=8')
        assert query('SHOW lemo.query_partitions')==[['8']]
        query('COMMIT')
        assert query('SHOW lemo.query_partitions')==[['6']]
        query('RESET lemo.query_partitions')
        assert query('SHOW lemo.query_partitions')==initial
        query('SET lemo.query_partitions TO 6')
        assert query('SHOW lemo.query_partitions') == [['6']]
        query('SET lemo.query_partitions TO DEFAULT')
        assert query('SHOW lemo.query_partitions') == initial
        query('BEGIN')
        query('SAVEPOINT released_parameters')
        query('SET LOCAL lemo.query_partitions TO 9')
        query('RELEASE SAVEPOINT released_parameters')
        assert query('SHOW lemo.query_partitions') == [['9']]
        query('ROLLBACK')
        assert query('SHOW lemo.query_partitions') == initial
        _,obsolete,_,_=client.query('SET lemo.partitions=4')
        assert obsolete and obsolete[0]['C']=='42602',obsolete
        _,obsolete,_,_=client.query('SET lemo.partitions=4')
        assert obsolete and obsolete[0]['C']=='42602',obsolete
        if args.case=='trace-contract' or os.environ.get('LEMO_QUERY_TRACE_ENABLED')=='1':
            query('SET trace = on')
        trace_session_queries={'on':[],'off':[]}
        policy_masters={}
        def native_request(options):
            assert len(options)%2==0,options
            saved=None;partitions=2;policy=[]
            registered={str(master_args[i+1]).split('=',1)[0]:str(master_args[i+1]).split('=',1)[1]
                        for i,key in enumerate(master_args) if key=='--shared-table'}
            for key,value in zip(options[::2],options[1::2]):
                if key=='--native-query':assert saved is None; saved=Path(value)
                elif key=='--partitions':partitions=int(value)
                elif key=='--shared-table':
                    name,path=str(value).split('=',1);assert registered.get(name)==path,(name,path,registered.get(name))
                else:
                    assert key in ('--join-strategy','--native-optimizer-rule','--aqe-rule','--aqe','--reuse-hash-partitioning','--state-aggregates'),key
                    policy.extend([key,str(value)])
            assert saved is not None and 1<=partitions<=10000,options
            return saved,partitions,policy
        def policy_master(policy,execute=False):
            key=tuple(policy)+(os.environ.get('LEMO_QUERY_TRACE_ENABLED',''),)
            if key not in policy_masters:
                directory=root/('policy-master-'+str(len(policy_masters)))
                # Source and authorization configuration is shared; every replay
                # starts from production policy defaults, then its explicit options.
                arguments=list(master_args[:4]);arguments[3]=directory
                policy_keys={'--join-strategy','--native-optimizer-rule','--aqe-rule','--aqe','--reuse-hash-partitioning','--state-aggregates'}
                for option,value in zip(master_args[4::2],master_args[5::2]):
                    if option not in policy_keys:arguments.extend([option,value])
                arguments.extend(policy)
                address=start(arguments,'coordinator-policy-'+str(len(policy_masters)))
                policy_masters[key]=[address,directory,False]
            entry=policy_masters[key]
            if execute and not entry[2]:
                start([binary,'worker',entry[0],'127.0.0.1:0',entry[1].with_name(entry[1].name+'-worker')],
                      'worker-policy-'+str(list(policy_masters).index(key)))
                if args.case in ('computed-join','distributed-global-windows','partitioned-window','distributed-subqueries','distributed-set-ops','distributed-aggregates','distributed-topn','distributed-generators','distributed-order','distributed-limit'):
                    start([binary,'worker',entry[0],'127.0.0.1:0',entry[1].with_name(entry[1].name+'-peer')],
                          'worker-policy-peer-'+str(list(policy_masters).index(key)))
                deadline=time.monotonic()+15
                while True:
                    text=run([binary,'cluster-members',entry[0]])
                    if len(text.splitlines())>(2 if args.case in ('computed-join','distributed-global-windows','partitioned-window','distributed-subqueries','distributed-set-ops','distributed-aggregates','distributed-topn','distributed-generators','distributed-order','distributed-limit') else 1):break
                    assert time.monotonic()<deadline,text
                    time.sleep(.03)
                entry[2]=True
            return entry[0],entry[1]
        def explain_native(options, *, expected_error=None):
            import grpc
            from grpc_transport import channel,call,_messages
            saved,partitions,policy=native_request(options);address,_=policy_master(policy)
            request=_messages().PlanExplanationRequest(principal=getpass.getuser(),partitions=partitions,plan=saved.read_bytes())
            deadline=time.monotonic()+30
            with channel(address) as connection:
                while True:
                    try:
                        response=call(connection,'Cluster','ExplainPlan',request,timeout=max(.001,deadline-time.monotonic()))
                        break
                    except grpc.RpcError as error:
                        if (error.code()!=grpc.StatusCode.RESOURCE_EXHAUSTED
                                or error.details()!='metadata planning registry busy; retry'
                                or time.monotonic()+.03>=deadline):
                            raise
                        time.sleep(.03)
            if expected_error is not None:
                assert response.HasField('error') and expected_error in response.error.message, response
                return
            assert not response.HasField('error'),response
            return response.description
        def execute_native(job,options):
            saved,partitions,policy=native_request(options);address,directory=policy_master(policy,execute=True)
            output=run([binary,'cluster-sql',address,job,'--native-query',saved,'--principal',getpass.getuser(),
                        '--partitions',str(partitions)])
            identity=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
            execution=next(directory.glob('session-*/'+identity))
            for name in ('stage-statistics.txt',):
                if (execution/name).is_file():shutil.copy2(execution/name,job/name)
            return output
        def observed_native_plan(options, output):
            from rpc_fixture import observe_queries

            identity = next(line.split('query_id=', 1)[1] for line in output.splitlines()
                            if line.startswith('accepted query_id='))
            _, _, policy = native_request(options)
            address, _ = policy_master(policy)
            observed = observe_queries(address)
            assert identity in observed, (identity, list(observed))
            return observed[identity].execution_plan
        def observed_result_stage(options, output):
            plan = observed_native_plan(options, output)
            saved, _, _ = native_request(options)
            saved.with_suffix('.observed-plan.txt').write_text(plan)
            return int(next(line.split()[1] for line in plan.splitlines() if line.startswith('result_stage ')))
        def inspected_native_plan(saved, options):
            physical = explain_native(options)
            if 'range_boundaries pending execution-time sampling' not in physical:
                return physical
            assert 'planning_path native' in physical and 'Exchange RangePartitioning' in physical, physical
            saved.with_suffix('.explain.txt').write_text(physical)
            output = execute_native(root/(saved.stem+'-execution'), options)
            return observed_native_plan(options, output)
        run([binary,'frontend','pg','bind',frontend,'--schema','business','--relation','orders','--source','orders'])
        if recovery:
            from pg_spark_aqe import run_spark_aqe
            run_spark_aqe(client=client, query=query, db=db, source_files=spark_source_files,
                          root=root, literal=literal, endpoint=endpoint, case=args.case, completion_gate=completion_gate)
            return
        bind_test_source(sockets/'.s.PGSQL.55439', 'items', 'items')
        if args.case in ('native-query-ordering', 'native-query-window-values'):
            bind_test_source(sockets/'.s.PGSQL.55439', 'window_cte_split', 'window_cte_split')
        bind_test_source(sockets/'.s.PGSQL.55439', 'money', 'money')
        for name in extra_tables+['money_overflow','floating','small_numbers','real_numbers','date_values','date_infinite']+list(using_files):
            bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        for name,path in statistics_tables:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        for name,path in optimizer_tables:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='uuid':bind_test_source(sockets/'.s.PGSQL.55439', 'uuid_values', 'uuid_values')
        if args.case=='integer-types':
            for name in integer_files:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='uint64-boundary':
            for name in ('uint64_boundary', 'uint64_rejection'):
                bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='temporal':
            for name in temporal_files:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='timestamp':bind_test_source(sockets/'.s.PGSQL.55439', 'timestamp_values', 'timestamp_values')
        if args.case=='blob':bind_test_source(sockets/'.s.PGSQL.55439', 'blob_values', 'blob_values')
        for name in native_files:bind_test_source(sockets/'.s.PGSQL.55439',name,name)
        timing_phase('scenario_execution')
        def failed(sql,state):
            rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']==state,(sql,errors,rows)
        if args.case in SPARK_READ_CASES:
            if args.case=='spark-read':
                from pg_spark_read import run_spark_read
                run_spark_read(client=client,query=query,db=db,source_files=spark_source_files,
                    root=root,literal=literal,failed=failed,workers=worker_processes,endpoint=endpoint)
            else:
                from pg_spark_aqe import run_spark_aqe
                run_spark_aqe(client=client,query=query,db=db,source_files=spark_source_files,
                    root=root,literal=literal,endpoint=endpoint,case=args.case)
            return
        if args.case=='resident-lifecycle':
            from pg_resident_lifecycle import run_lifecycle
            def replace_client(value):
                nonlocal client
                client=value
            run_lifecycle(binary=binary,root=root,endpoint=endpoint,run=run,start=start,
                install=install,sockets=sockets,frontend=frontend,db=db,file=file,typed=typed,
                client=client,clients=clients,children=children,worker_process=worker_process,
                master_process=master_process,postmaster=postmaster,query=query,failed=failed,
                literal=literal,replace_client=replace_client)
            return
        def native_oracle(sql,ordered=True,reference=None,error=None,integer_slots=(),floating_tolerance=None,reference_error=None,rewrite_count=True):
            """Compare every value and public field against the pinned native engine."""
            assert duckdb.__version__=='2.0.0',duckdb.__version__
            reference=(reference or prepared_reference(sql,oracle_prepared)).replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','money').replace('business.date_values','read_parquet('+literal(dates_file)+')')
            reference=oracle_numeric_sql(reference)
            if rewrite_count:
                reference=oracle_count_sql(reference)
            if error is not None:
                state,message=error
                oracle_message=reference_error or message
                try:db.execute(reference).fetchall()
                except duckdb.Error as failure:assert oracle_message.casefold() in str(failure).casefold(),(sql,str(failure),oracle_message)
                else:raise AssertionError(('native oracle did not fail',sql))
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and errors[0]['C']==state and message.casefold() in errors[0]['M'].casefold(),(sql,rows,errors)
                return {'sql':sql,'sqlstate':state,'message':message,'actual_message':errors[0]['M'],'oracle':'DuckDB 2.0.0'}
            result=db.execute(reference);native_types=[str(field[1]) for field in result.description];native_names=[field[0].lower() for field in result.description]
            if any(kind in ('DATE','TIME') or kind.startswith('TIMESTAMP') for kind in native_types):
                names=['__oracle_col_'+str(i) for i in range(len(native_types))]
                projection=','.join('CAST('+name+' AS VARCHAR)' if kind in ('DATE','TIME') or kind.startswith('TIMESTAMP') else name for name,kind in zip(names,native_types))
                expected=db.execute('SELECT '+projection+' FROM ('+reference.strip().rstrip(';')+') AS oracle_rows('+','.join(names)+')').fetchall()
            else:expected=result.fetchall()
            rows,errors,description,_=client.query(sql);assert not errors,(sql,errors)
            offset=2;fields=[];field_names=[]
            for _ in range(struct.unpack('!H',description[:2])[0]):
                end=description.index(b'\0',offset)
                field_names.append(description[offset:end].decode())
                offset=end+1
                _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18;fields.append((oid,typmod))
            oids={'BOOLEAN':16,'TINYINT':21,'UTINYINT':21,'SMALLINT':21,'USMALLINT':23,'INTEGER':23,'UINTEGER':20,'BIGINT':20,'UBIGINT':1700,'HUGEINT':1700,'FLOAT':700,'DOUBLE':701,'VARCHAR':25,'DATE':1082,'TIME':1083,'TIMESTAMP':1114,'TIMESTAMP WITH TIME ZONE':1184,'UUID':2950,'BLOB':17}
            for column,(kind,label,(oid,typmod)) in enumerate(zip(native_types,native_names,fields)):
                if kind.startswith('DECIMAL('):
                    precision,scale=map(int,kind[8:-1].split(','));assert (oid,typmod)==(1700,4+(precision<<16)+scale),(sql,kind,fields)
                else:
                    public_oid=23 if column in integer_slots or label.startswith(('ntile(','grouping(')) else oids[kind]
                    if column in integer_slots:assert kind=='BIGINT',(sql,column,kind)
                    assert oid==public_oid,(sql,native_types,fields)
            def normalized(row,wire=False):
                values=[]
                for value,kind in zip(row,native_types):
                    if value is None:values.append(None)
                    elif kind=='BOOLEAN':values.append(value=='t' if wire else value)
                    elif kind in ('VARCHAR','DATE','TIME','UUID'):values.append(str(value).replace(' (BC)',' BC'))
                    elif kind=='BLOB':values.append(value if wire else '\\x'+value.hex())
                    elif kind.startswith('TIMESTAMP'):
                        import datetime
                        values.append(value if value in ('infinity','-infinity') else datetime.datetime.fromisoformat(value) if isinstance(value,str) else value)
                    else:
                        number=Decimal(str(value));values.append('NaN' if number.is_nan() else number)
                return tuple(values)
            actual=[normalized(row,True) for row in rows];wanted=[normalized(row) for row in expected]
            if floating_tolerance is None:
                equal=actual==wanted if ordered else Counter(actual)==Counter(wanted)
            else:
                def same_row(left,right):
                    return len(left)==len(right) and all(a==b or (kind in ('FLOAT','DOUBLE') and
                        isinstance(a,Decimal) and isinstance(b,Decimal) and
                        math.isclose(float(a),float(b),rel_tol=floating_tolerance,abs_tol=floating_tolerance))
                        for a,b,kind in zip(left,right,native_types))
                if ordered:
                    equal=len(actual)==len(wanted) and all(same_row(a,b) for a,b in zip(actual,wanted))
                else:
                    remaining=list(wanted);equal=len(actual)==len(wanted)
                    for row in actual:
                        match=next((i for i,other in enumerate(remaining) if same_row(row,other)),None)
                        if match is None:equal=False;break
                        remaining.pop(match)
            assert len(fields)==len(native_types) and equal,(sql,rows,expected,fields,native_types)
            return {'sql':sql,'rows':rows,'expected':[[None if value is None else str(value) for value in row] for row in expected],'fields':fields,'field_names':field_names,'native_types':native_types,'oracle':'DuckDB 2.0.0'}
        def native_baseline(sql,reference=None,ordered=True,integer_slots=()):
            reference=(reference or prepared_reference(sql,oracle_prepared)).replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','money').replace('business.date_values','read_parquet('+literal(dates_file)+')')
            reference=oracle_count_sql(oracle_numeric_sql(reference))
            try:
                result=db.execute(reference);kinds=[str(field[1]) for field in result.description]
                if any(kind=='TIMESTAMP WITH TIME ZONE' for kind in kinds):
                    names=['__oracle_check_'+str(i) for i in range(len(kinds))]
                    projection=','.join('CAST('+name+' AS VARCHAR)' if kind=='TIMESTAMP WITH TIME ZONE' else name for name,kind in zip(names,kinds))
                    db.execute('SELECT '+projection+' FROM ('+reference.strip().rstrip(';')+') AS oracle_rows('+','.join(names)+')').fetchall()
                else:result.fetchall()
            except duckdb.Error as failure:
                message=next((text for text in ['more than one row','division by zero','out of range','not in timestamp range','overflow','negative','must be greater than zero','Invalid RANGE PRECEDING value','Invalid RANGE FOLLOWING value','must appear in the GROUP BY clause','must be a constant expression','Could not cast value','NULL'] if text.casefold() in str(failure).casefold()),None)
                assert message is not None,(sql,type(failure).__name__,str(failure))
                record=native_oracle(sql,reference=reference,error=('XX000',message));record['native_error_type']=type(failure).__name__;record['native_error']=str(failure);return record
            return native_oracle(sql,reference=reference,ordered=ordered,integer_slots=integer_slots)
        if args.case=='physical-boundary-contracts':
            # SQL exercises production composition. Optimizer-projected UNION arms
            # do not prove the heterogeneous slot maps covered by the C++ fixture.
            scenarios=[
                ('scalar_one','SELECT (SELECT amount FROM business.orders WHERE user_id=1) AS chosen',['chosen']),
                ('scalar_null','SELECT (SELECT amount FROM business.orders WHERE user_id=0) AS chosen',['chosen']),
                ('scalar_empty','SELECT (SELECT amount FROM business.orders WHERE user_id<0) AS chosen',['chosen']),
                ('exists_empty','SELECT EXISTS(SELECT amount FROM business.orders WHERE user_id<0) AS present',['present']),
                ('exists_null','SELECT EXISTS(SELECT amount FROM business.orders WHERE user_id=0) AS present',['present']),
                ('notin_null','SELECT user_id FROM business.orders WHERE user_id<4 AND user_id NOT IN (SELECT amount FROM business.orders WHERE user_id<2) ORDER BY user_id',['user_id']),
                ('notin_empty','SELECT user_id FROM business.orders WHERE user_id<4 AND user_id NOT IN (SELECT amount FROM business.orders WHERE user_id<0) ORDER BY user_id',['user_id']),
                ('shared_filters','WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.orders WHERE user_id<8) SELECT a.user_id,a.amount AS av,b.amount AS bv FROM x a JOIN x b ON a.user_id=b.user_id WHERE a.user_id>1 AND b.amount<6 ORDER BY a.user_id',['user_id','av','bv']),
                ('shared_multiple_consumers','WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.orders WHERE user_id<8) SELECT user_id,amount FROM x WHERE user_id<2 UNION ALL SELECT user_id,amount FROM x WHERE user_id>5 ORDER BY user_id',['user_id','amount']),
                ('shared_unfiltered_consumer',
                 'WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.orders WHERE user_id<8) '
                 'SELECT 0 AS branch,user_id,amount AS value FROM x UNION ALL '
                 'SELECT 1 AS branch,user_id,user_id AS value FROM x WHERE amount>5 ORDER BY branch,user_id',
                 ['branch','user_id','value']),
                ('union_source_widths','SELECT user_id AS key,amount AS val FROM business.orders WHERE user_id<3 UNION ALL SELECT id::bigint AS key,amount AS val FROM business.items WHERE id<3 ORDER BY key,val NULLS FIRST',['key','val']),
                ('union_reordered_columns','SELECT amount AS first_value,user_id AS second_value FROM business.orders WHERE user_id<3 UNION ALL SELECT id::bigint AS first_value,amount AS second_value FROM business.items WHERE id<3 ORDER BY first_value NULLS FIRST,second_value',['first_value','second_value']),
                ('union_duplicate_branch','SELECT user_id,amount FROM business.orders WHERE user_id<3 UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<3 ORDER BY user_id,amount NULLS FIRST',['user_id','amount']),
                ('union_empty_consumer','SELECT key,sum(val::double precision) AS total FROM (SELECT user_id AS key,amount AS val FROM business.orders WHERE user_id<0 UNION ALL SELECT id::bigint AS key,amount AS val FROM business.items WHERE id<4) u WHERE key>0 GROUP BY key ORDER BY key',['key','total']),
            ]
            records=[]
            execution_failures=[]
            for name,sql,names in scenarios:
                reference=sql.replace('business.orders','read_parquet('+literal(file)+')')
                try:
                    record=native_oracle(sql,reference=reference,ordered=True)
                    assert record['field_names']==names,(name,record['field_names'])
                except AssertionError as error:
                    execution_failures.append(name)
                    print('FAIL physical-boundary-contracts execution '+name+' '+str(error)[:700],flush=True)
                    continue
                record.update(name=name)
                records.append(record)
                print('PASS physical-boundary-contracts execution '+name,flush=True)
            sql='SELECT (SELECT amount FROM business.orders WHERE user_id<2) AS chosen'
            record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),
                error=('21000','SCALAR_SUBQUERY_TOO_MANY_ROWS'),reference_error='more than one row')
            record.update(name='scalar_multiple_rows');records.append(record)
            (root/'physical-boundary-contracts.json').write_text(json.dumps({
                'status':'execution_failed' if execution_failures else 'execution_passed',
                'scenarios':records,'execution_failures':execution_failures},indent=2)+'\n')
            assert not execution_failures,execution_failures
            for (name,sql,_),record in zip(scenarios,records):
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record['explain']=explanation
                (root/'physical-boundary-contracts.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-boundary-contracts '+name,flush=True)
            (root/'physical-boundary-contracts.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; closed subqueries, shared consumers and SQL UNION composition; no Range or heterogeneous C++ slot-map proof'},indent=2)+'\n')
            print('PASS resident PG physical-boundary-contracts',root)
            return
        if args.case=='physical-computation-contracts':
            scenarios=[
                ('multi_join_residual','SELECT a.user_id AS aid,b.user_id AS bid,c.user_id AS cid FROM business.orders a JOIN business.orders b ON a.user_id=b.user_id AND a.amount<=b.amount JOIN business.orders c ON b.user_id=c.user_id AND c.amount>a.amount-1 WHERE a.user_id<7 ORDER BY aid,bid,cid'),
                ('join_null_residual','SELECT a.user_id AS aid,b.user_id AS bid FROM business.orders a JOIN business.orders b ON a.user_id=b.user_id AND a.amount IS NULL WHERE a.user_id<7 ORDER BY aid,bid'),
                ('join_empty','SELECT a.user_id AS aid,b.user_id AS bid FROM business.orders a JOIN (SELECT user_id,amount FROM business.orders WHERE user_id<0) b ON a.user_id=b.user_id AND a.amount>b.amount ORDER BY aid,bid'),
                ('composite_group_filter','SELECT user_id%3 AS bucket,user_id%2 AS parity,SUM(amount::double precision) FILTER(WHERE amount>1) AS total FROM business.orders WHERE user_id<12 GROUP BY user_id%3,user_id%2 ORDER BY bucket,parity'),
                ('aggregate_distinct_filter','SELECT SUM(DISTINCT amount::double precision) FILTER(WHERE user_id<8) AS total FROM business.orders'),
                ('values_duplicate_null','SELECT v.k,v.n FROM (VALUES (1::bigint,NULL::double precision),(1::bigint,NULL::double precision),(2::bigint,3::double precision)) v(k,n) ORDER BY k,n NULLS FIRST'),
                ('values_empty_aggregate','SELECT SUM(v.n) AS total FROM (VALUES (1::bigint,2::double precision),(2::bigint,NULL::double precision)) v(k,n) WHERE v.k<0'),
                ('series_empty','SELECT s.n FROM generate_series(4::bigint,1::bigint,1::bigint) s(n) ORDER BY n'),
                ('series_negative_step',"SELECT s.n FROM generate_series(5::bigint,1::bigint,CAST('-2' AS bigint)) s(n) ORDER BY n DESC"),
                ('series_seed_join','SELECT v.k,s.n FROM (VALUES (1::bigint),(1::bigint),(3::bigint),(NULL::bigint)) v(k) JOIN generate_series(1::bigint,3::bigint) s(n) ON v.k=s.n ORDER BY k,n'),
                ('shared_values_series','WITH seed AS MATERIALIZED (SELECT v.k,s.n FROM (VALUES (1::bigint),(1::bigint),(2::bigint)) v(k) JOIN generate_series(1::bigint,2::bigint) s(n) ON v.k=s.n) SELECT a.k AS ak,b.k AS bk,a.n AS an,b.n AS bn FROM seed a JOIN seed b ON a.k=b.k ORDER BY ak,bk,an,bn'),
            ]
            records=[]
            for name,sql in scenarios:
                print('RUN physical-computation-contracts '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True)
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-computation-contracts.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-computation-contracts '+name,flush=True)
            ordered_aggregate='SELECT user_id%3 AS bucket,SUM(amount::double precision ORDER BY user_id DESC) AS chosen FROM business.orders WHERE user_id<10 GROUP BY user_id%3 ORDER BY bucket'
            db.execute(ordered_aggregate.replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
            rejected_rows,errors,_,_=client.query(ordered_aggregate)
            assert not rejected_rows and errors and errors[0]['C']=='0A000' and 'frontend/unsupported_aggregate' in errors[0]['M'],(rejected_rows,errors)
            unary_step='SELECT s.n FROM generate_series(5::bigint,1::bigint,-2::bigint) s(n) ORDER BY n DESC'
            db.execute(unary_step).fetchall()
            rejected_rows,step_errors,_,_=client.query(unary_step)
            assert not rejected_rows and step_errors and step_errors[0]['C']=='0A000' and 'arguments require fixed literals/parameters' in step_errors[0]['M'],(rejected_rows,step_errors)
            records.append({'name':'series_unary_step_not_restored','sql':unary_step,'kind':'expected_capability_rejection','sqlstate':'0A000','oracle_accepts':True})
            print('PASS physical-computation-contracts series_unary_step_not_restored (expected capability rejection)',flush=True)
            records.append({'name':'aggregate_order_not_restored','sql':ordered_aggregate,'kind':'expected_capability_rejection','sqlstate':'0A000','oracle_accepts':True})
            print('PASS physical-computation-contracts aggregate_order_not_restored (expected capability rejection)',flush=True)
            (root/'physical-computation-contracts.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; computation contracts across relational inputs'},indent=2)+'\n')
            print('PASS resident PG physical-computation-contracts',root)
            return
        if args.case in ('physical-chain-audit','physical-evaluation-demand','physical-shared-prefix-rows'):
            # Observation only: each product query executes once, and a failed
            # family must not hide the remaining independent observations.
            baseline={'commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'oracle':'DuckDB '+duckdb.__version__,'environment':'resident PG/master/two local registered Workers','binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'module_sha256':hashlib.sha256(module.read_bytes()).hexdigest(),'working_tree_dirty':bool(subprocess.check_output(['git','status','--porcelain'],cwd=ROOT,text=True).strip())}
            records=[]
            output=root/(args.case+'.json')
            bag='SELECT user_id%3 AS k FROM business.orders WHERE user_id<8 UNION ALL SELECT user_id%3 AS k FROM business.orders WHERE user_id<4'
            scenarios=[]
            for operation,nullable in [('EXCEPT ALL',False),('INTERSECT ALL',True)]:
                rhs='SELECT user_id%3 AS k FROM business.orders WHERE user_id<3' if nullable else 'SELECT 2::bigint AS k FROM business.orders WHERE user_id<8'
                if nullable:rhs+=' UNION ALL SELECT NULL::bigint AS k'
                membership='(SELECT k FROM ('+bag+') bag '+operation+' SELECT k FROM ('+rhs+') rhs)'
                # Preserve NULL through INTERSECT ALL on both bags; NOT IN must
                # then retain UNKNOWN rather than silently becoming an antijoin.
                if nullable:
                    nullable_bag=bag+' UNION ALL SELECT NULL::bigint AS k'
                    membership='(SELECT k FROM ('+nullable_bag+') bag '+operation+' SELECT k FROM ('+rhs+') rhs)'
                sql='SELECT user_id%3 AS k,GROUPING(user_id%3) AS omitted,COUNT(*) AS n,SUM(amount::double precision) AS total FROM business.orders WHERE user_id<10 AND user_id%3 NOT IN '+membership+' GROUP BY GROUPING SETS ((user_id%3),()) ORDER BY omitted,k NULLS FIRST'
                scenarios.append(('set_bag_'+('intersect_null' if nullable else 'except_nonnull'),sql,False))
            # Fixed DuckDB v2.0.0 test_materialized_cte.test uses this 10M/5M
            # boundary so producer prefetch cannot reach the late error before
            # a finite reader stops. Keep the upstream size and error boundary.
            producer="WITH s AS MATERIALIZED (SELECT i,CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS bigint) AS v FROM generate_series(1::bigint,10000000::bigint) t(i)) "
            scenarios.append(('shared_limited_consumer',producer+'SELECT v FROM s LIMIT 1',False))
            scenarios.append(('shared_limited_and_full_consumer',producer+'SELECT v::double precision AS value FROM (SELECT v FROM s LIMIT 1) limited UNION ALL SELECT SUM(v::double precision) AS value FROM s',True))
            if args.case=='physical-evaluation-demand':
                scenarios.extend([
                    ('shared_two_prefixes',producer+'SELECT v FROM (SELECT v FROM s LIMIT 1) a UNION ALL SELECT v FROM (SELECT v FROM s LIMIT 3 OFFSET 2) b',False),
                    ('shared_filtered_prefix',producer+'SELECT v FROM s WHERE i%2=0 LIMIT 2',False),
                    ('ordinary_project_prefix',"SELECT CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS bigint) AS v FROM generate_series(1::bigint,10000000::bigint) t(i) LIMIT 1",False),
                    ('complete_producer_inner_prefix',"WITH s AS MATERIALIZED (SELECT CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS bigint) AS v FROM generate_series(1::bigint,10000000::bigint) t(i) LIMIT 1) SELECT SUM(v::double precision) FROM s",False),
                    ('shared_full_only',producer+'SELECT SUM(v::double precision) FROM s',True),
                    ('shared_full_first',producer+'SELECT SUM(v::double precision) AS v FROM s UNION ALL SELECT v::double precision FROM (SELECT v FROM s LIMIT 1) limited',True),
                    ('shared_zero',producer+'SELECT v FROM s LIMIT 0',False),
                    ('shared_possible_full',producer+'SELECT v FROM (SELECT v::double precision AS v FROM (SELECT v FROM s LIMIT 1) limited UNION ALL SELECT SUM(v::double precision) AS v FROM s) u LIMIT 1',True),
                ])
            if args.case=='physical-shared-prefix-rows':
                scenarios=[('shared_ordered_prefix_rows','WITH s AS MATERIALIZED (SELECT user_id AS k FROM business.orders WHERE user_id<10) SELECT k FROM (SELECT k FROM s ORDER BY k LIMIT 2) a UNION ALL SELECT k FROM (SELECT k FROM s ORDER BY k LIMIT 3 OFFSET 4) b ORDER BY k',False)]
                branches=["(SELECT SUM(CAST(CAST(CASE WHEN user_id<0 THEN 'bad' ELSE '1' END AS bigint) AS double precision)) AS v"+str(n)+",COUNT(*) AS n"+str(n)+" FROM business.orders WHERE user_id<"+str(n)+") b"+str(n) for n in (3,5,7)]
                scenarios.append(('finite_cross_output_slots','SELECT * FROM '+','.join(branches)+' LIMIT 1',False))
            for name,sql,oracle_should_error in scenarios:
                print('OBSERVE '+args.case+' '+name,flush=True)
                reference=sql.replace('business.orders','read_parquet('+literal(file)+')')
                record={'name':name,'sql':sql,'reference':reference,'product_execution_pass':False}
                expected=None;oracle_error=None;native_types=[]
                # An oracle execution error can leave native pipeline state
                # behind. Isolate scenarios and retain timeouts as invalid
                # baselines, never as an expected product error or a pass.
                oracle_program="""import duckdb,json,sys
try:
    native=duckdb.connect().execute(sys.argv[1])
    result={'status':'success','types':[str(f[1]) for f in native.description],
            'rows':[[None if v is None else str(v) for v in row] for row in native.fetchall()]}
except duckdb.Error as failure:
    result={'status':'error','type':type(failure).__name__,'message':str(failure)}
print(json.dumps(result))
"""
                oracle_timeout=False
                try:
                    completed=subprocess.run([sys.executable,'-c',oracle_program,reference],text=True,capture_output=True,timeout=20,check=True)
                    record['oracle']=json.loads(completed.stdout)
                    native_types=record['oracle'].get('types',[])
                    expected=record['oracle'].get('rows')
                    oracle_error=record['oracle'].get('message')
                except (subprocess.TimeoutExpired,subprocess.CalledProcessError) as failure:
                    oracle_timeout=True
                    oracle_error=str(failure)
                    record['oracle']={'status':'baseline_failure','type':type(failure).__name__,'message':oracle_error}
                oracle_valid=not oracle_timeout and (oracle_error is not None)==oracle_should_error
                if oracle_should_error:oracle_valid=oracle_valid and 'bad' in (oracle_error or '') and 'convert' in (oracle_error or '').casefold()
                record['oracle_fixture_valid']=oracle_valid
                try:
                    explain_rows,explain_errors,_,_=client.query('EXPLAIN (FORMAT JSON) '+sql)
                    record['explain']={'rows':explain_rows,'errors':explain_errors}
                except Exception as failure:
                    record['explain']={'exception_type':type(failure).__name__,'message':str(failure)}
                try:
                    rows,errors,description,_=client.query(sql)
                    record['product']={'rows':rows,'errors':errors,'description_hex':description.hex() if description else ''}
                    if errors:
                        message=errors[0].get('M','');state=errors[0].get('C','')
                        record['status']='execution_error'
                        if 'unsupported native intermediate type' in message or 'unsupported PG type' in message:record['status']='type_blocker'
                        elif state=='0A000' or 'physical_capability_unavailable' in message:record['status']='explicit_capability'
                        elif oracle_valid and oracle_error is not None and 'bad' in message and 'convert' in message.casefold():record['status']='matched'
                    elif not oracle_valid or oracle_error is not None:
                        record['status']='mismatch'
                    else:
                        def audit_rows(values):
                            return [tuple(None if value is None else Decimal(str(value)) for value in row) for row in values]
                        record['status']='matched' if audit_rows(rows)==audit_rows(expected) else 'mismatch'
                        record['product_execution_pass']=record['status']=='matched'
                except Exception as failure:
                    record['status']='execution_error'
                    record['product']={'exception_type':type(failure).__name__,'message':str(failure)}
                if not oracle_valid:record['status']='oracle_blocked'
                records.append(record)
                output.write_text(json.dumps({'status':'observing','baseline':baseline,'records':records},indent=2)+'\n')
                print('OBSERVED '+args.case+' '+name+' '+record['status'],flush=True)
            output.write_text(json.dumps({'status':'observation_complete','product_pass':all(r['status']=='matched' and r['oracle_fixture_valid'] for r in records),'baseline':baseline,'records':records,'scope':str(len(scenarios))+' independent SQL observations; completion does not imply product correctness'},indent=2)+'\n')
            print('OBSERVATION COMPLETE '+args.case,root)
            assert all(record['oracle_fixture_valid'] for record in records),'invalid oracle scenario; inspect '+str(output)
            if args.case in ('physical-evaluation-demand','physical-shared-prefix-rows'):
                assert all(record['status']=='matched' for record in records),'evaluation demand correctness failure; inspect '+str(output)
            return
        if args.case=='physical-cte-inputs':
            records=[]
            for branches in (2,3):
                for empty in (False,True):
                    producer='SELECT user_id AS k,amount::double precision AS v FROM business.orders'+(' WHERE user_id<0' if empty else '')
                    prefix='WITH a AS MATERIALIZED ('+producer+'), b AS MATERIALIZED (SELECT k,v FROM a) '
                    # Q14 shape: all scalar reads stay inside the complete UNION input.
                    predicate='v>(SELECT AVG(v) FROM b) OR v IS NULL'
                    union=' UNION ALL '.join('SELECT k,v FROM '+source+' WHERE '+predicate for source in (['a','b']+(['a'] if branches==3 else [])))
                    sql=prefix+'SELECT k,GROUPING(k) AS omitted,SUM(v) AS total FROM ('+union+') u GROUP BY ROLLUP(k) ORDER BY omitted,k NULLS FIRST'
                    name='shared_dependent_'+str(branches)+('_empty' if empty else '')
                    print('RUN physical-cte-inputs '+name,flush=True)
                    record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True,integer_slots=(1,))
                    record.update(name=name);records.append(record)
            prefix='WITH a AS MATERIALIZED (SELECT value AS v FROM business.floating), b AS MATERIALIZED (SELECT v FROM a) '
            union='SELECT v FROM a UNION ALL SELECT v FROM b UNION ALL SELECT v FROM a'
            for name,predicate in [('null_scalar_avg','v>(SELECT AVG(v) FROM b) OR v IS NULL'),('case_scalar_guard','CASE WHEN v IS NULL THEN true ELSE v>(SELECT AVG(v) FROM b) END'),('case_empty_scalar_guard','CASE WHEN v IS NOT NULL THEN true ELSE (SELECT v FROM b WHERE v IS NOT NULL AND false)>0::double precision END')]:
                filtered=' UNION ALL '.join('SELECT v FROM '+source+' WHERE '+predicate for source in ('a','b','a'))
                sql=prefix+'SELECT v,GROUPING(v) AS omitted,SUM(v) AS total FROM ('+filtered+') u GROUP BY ROLLUP(v) ORDER BY omitted,v NULLS FIRST'
                print('RUN physical-cte-inputs '+name,flush=True)
                record=native_oracle(sql,reference=sql.replace('business.floating','read_parquet('+literal(floating_file)+')'),ordered=True,integer_slots=(1,))
                record.update(name=name);records.append(record)
            predicate='v>(SELECT v FROM b WHERE v IS NOT NULL)'
            filtered=' UNION ALL '.join('SELECT v FROM '+source+' WHERE '+predicate for source in ('a','b','a'))
            sql=prefix+'SELECT v,GROUPING(v) AS omitted,SUM(v) AS total FROM ('+filtered+') u GROUP BY ROLLUP(v)'
            record=native_oracle(sql,reference=sql.replace('business.floating','read_parquet('+literal(floating_file)+')'),error=('XX000','more than one row'))
            record.update(name='scalar_multiple_rows');records.append(record)
            # A scalar read outside UNION has a CrossProduct LCA. Moving an owner
            # through that Join would exceed the complete-UNION scope contract.
            sql='WITH a AS MATERIALIZED (SELECT user_id AS k,amount::double precision AS v FROM business.orders), b AS MATERIALIZED (SELECT k,v FROM a) SELECT k,GROUPING(k) AS omitted,SUM(v) AS total FROM (SELECT k,v FROM a UNION ALL SELECT k,v FROM b) u WHERE v>(SELECT AVG(v) FROM b) OR v IS NULL GROUP BY ROLLUP(k) ORDER BY omitted,k NULLS FIRST'
            oracle_rows=db.execute(sql.replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
            rejected_rows,errors,_,_=client.query(sql)
            assert not rejected_rows and errors and 'GroupingSets key has no proven materialized input binding' in errors[0]['M'],(rejected_rows,errors)
            records.append({'name':'scalar_outside_union_not_restored','sql':sql,'kind':'expected_capability_rejection','sqlstate':errors[0]['C'],'message':errors[0]['M'],'oracle_accepts':True,'oracle_row_count':len(oracle_rows),'execution_pass':False})
            print('PASS physical-cte-inputs scalar_outside_union_not_restored (expected capability rejection; no execution pass)',flush=True)
            (root/'physical-cte-inputs.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'shared/dependent CTE UNION grouping input, scalar AVG, NULL, empty and conditional scalar demand'},indent=2)+'\n')
            print('PASS resident PG physical-cte-inputs',root)
            return
        if args.case=='physical-closed-inputs':
            scenarios=[
                ('shared_inequality_order_slice','WITH shared AS MATERIALIZED (SELECT user_id FROM business.orders WHERE user_id<5) SELECT l.user_id AS left_id,r.user_id AS right_id FROM shared l JOIN shared r ON l.user_id<r.user_id ORDER BY r.user_id DESC,l.user_id LIMIT 7', ['left_id','right_id']),
                ('grouping_join','SELECT l.user_id,GROUPING(l.user_id) AS omitted,SUM(r.amount::double precision) AS total FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<8 GROUP BY GROUPING SETS ((l.user_id),()) ORDER BY omitted,l.user_id NULLS FIRST', ['user_id','omitted','total']),
                ('grouping_computed_project','SELECT q.bucket,GROUPING(q.bucket) AS omitted,SUM(q.metric) AS total FROM (SELECT user_id%3 AS bucket,amount::double precision+user_id AS metric FROM business.orders WHERE user_id<8) q GROUP BY GROUPING SETS ((q.bucket),()) ORDER BY omitted,q.bucket NULLS FIRST', ['bucket','omitted','total']),
                ('grouping_nested_aggregate','SELECT q.bucket,GROUPING(q.bucket) AS omitted,SUM(q.subtotal) AS total FROM (SELECT user_id%3 AS bucket,SUM(amount::double precision) AS subtotal FROM business.orders GROUP BY user_id%3) q GROUP BY GROUPING SETS ((q.bucket),()) ORDER BY omitted,q.bucket NULLS FIRST', ['bucket','omitted','total']),
                ('grouping_union_duplicate_sets','SELECT q.bucket,GROUPING(q.bucket) AS omitted,SUM(q.metric) AS total FROM (SELECT user_id%3 AS bucket,amount::double precision AS metric FROM business.orders WHERE user_id<5 UNION ALL SELECT user_id%3 AS bucket,amount::double precision AS metric FROM business.orders WHERE user_id<3) q GROUP BY GROUPING SETS ((q.bucket),(),(q.bucket)) ORDER BY omitted,q.bucket NULLS FIRST,total NULLS FIRST', ['bucket','omitted','total']),
                ('grouping_real_and_synthetic_null','SELECT q.bucket,GROUPING(q.bucket) AS omitted,COUNT(*) AS row_count,SUM(q.metric) AS total FROM (SELECT NULLIF(user_id%3,0) AS bucket,amount::double precision AS metric FROM business.orders) q GROUP BY GROUPING SETS ((q.bucket),()) ORDER BY omitted,q.bucket NULLS FIRST', ['bucket','omitted','row_count','total']),
                ('grouping_empty_join','SELECT l.user_id,GROUPING(l.user_id) AS omitted,COUNT(*) AS row_count,SUM(r.amount::double precision) AS total FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<0 GROUP BY GROUPING SETS ((l.user_id),(),()) ORDER BY omitted,l.user_id NULLS FIRST', ['user_id','omitted','row_count','total']),
                ('grouping_materialized_input','WITH shared AS MATERIALIZED (SELECT l.user_id AS bucket,r.amount::double precision AS metric FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<8) SELECT bucket,GROUPING(bucket) AS omitted,SUM(metric) AS total FROM shared GROUP BY GROUPING SETS ((bucket),()) ORDER BY omitted,bucket NULLS FIRST', ['bucket','omitted','total']),
                ('grouping_shared_join_occurrences','WITH shared AS MATERIALIZED (SELECT user_id FROM business.orders WHERE user_id<5) SELECT r.user_id,GROUPING(r.user_id) AS omitted,SUM(l.user_id::double precision) AS total FROM shared l JOIN shared r ON l.user_id<r.user_id GROUP BY GROUPING SETS ((r.user_id),()) ORDER BY omitted,r.user_id NULLS FIRST', ['user_id','omitted','total']),
                ('grouping_disjoint_keys','SELECT user_id,amount,GROUPING(user_id,amount) AS omitted,COUNT(*) AS row_count FROM business.orders GROUP BY GROUPING SETS ((user_id),(amount),()) ORDER BY omitted,user_id NULLS FIRST,amount NULLS FIRST', ['user_id','amount','omitted','row_count']),
                ('closed_failable_input_slice',"SELECT l.user_id,(SELECT CAST(CASE WHEN r.user_id=0 THEN 'bad' ELSE '1' END AS bigint) FROM business.orders r WHERE r.user_id%2=1 ORDER BY r.user_id LIMIT 1) AS picked FROM business.orders l WHERE l.user_id<3 ORDER BY l.user_id", ['user_id','picked']),
                ('scalar_join_slice_input','SELECT l.user_id,(SELECT MAX(q.metric) FROM (SELECT r.user_id,t.amount::double precision AS metric FROM business.orders r JOIN business.orders t ON r.user_id=t.user_id ORDER BY t.amount NULLS LAST,t.user_id LIMIT 9 OFFSET 1) q WHERE q.user_id=l.user_id) AS chosen FROM business.orders l WHERE l.user_id<6 ORDER BY l.user_id', ['user_id','chosen']),
                ('exists_aggregate_input','SELECT l.user_id,EXISTS(SELECT 1 FROM (SELECT r.user_id,SUM(r.amount::double precision) AS total FROM business.orders r GROUP BY r.user_id) q WHERE q.user_id=l.user_id AND q.total>0) AS present FROM business.orders l WHERE l.user_id<6 ORDER BY l.user_id', ['user_id','present']),
                ('scalar_union_input','SELECT l.user_id,(SELECT MAX(q.metric) FROM (SELECT r.user_id,r.amount::double precision AS metric FROM business.orders r WHERE r.user_id<5 UNION ALL SELECT s.user_id,s.amount::double precision AS metric FROM business.orders s WHERE s.user_id<3) q WHERE q.user_id=l.user_id) AS chosen FROM business.orders l WHERE l.user_id<7 ORDER BY l.user_id', ['user_id','chosen']),
                ('scalar_aggregate_slice_input','SELECT l.user_id,(SELECT q.total FROM (SELECT user_id,SUM(amount::double precision) AS total FROM business.orders GROUP BY user_id ORDER BY user_id LIMIT 1) q) AS chosen FROM business.orders l WHERE l.user_id<5 ORDER BY l.user_id', ['user_id','chosen']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-closed-inputs '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True,integer_slots=tuple(i for i,name in enumerate(names) if name=='omitted'))
                assert record['field_names']==names,(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-closed-inputs.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-closed-inputs '+name,flush=True)
            cardinality_sql='SELECT l.user_id,(SELECT q.total FROM (SELECT user_id,SUM(amount::double precision) AS total FROM business.orders GROUP BY user_id) q WHERE q.user_id<3) AS chosen FROM business.orders l WHERE l.user_id<2 ORDER BY l.user_id'
            print('RUN physical-closed-inputs scalar_aggregate_cardinality_error',flush=True)
            record=native_oracle(cardinality_sql,reference=cardinality_sql.replace('business.orders','read_parquet('+literal(file)+')'),error=('XX000','more than one row'))
            record.update(name='scalar_aggregate_cardinality_error');records.append(record)
            print('PASS physical-closed-inputs scalar_aggregate_cardinality_error',flush=True)
            (root/'physical-closed-inputs.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; GroupingSets and closed native regions consuming derived physical input domains'},indent=2)+'\n')
            print('PASS resident PG physical-closed-inputs',root)
            return
        if args.case=='physical-row-domains':
            scenarios=[
                ('source_row_count','SELECT COUNT(*) AS all_rows,COUNT(NULLIF(user_id%3,0)) AS nonnull_rows,COUNT(1) AS constant_rows FROM business.orders', ['all_rows','nonnull_rows','constant_rows']),
                ('zero_business_projection','SELECT COUNT(*) AS rows_after_projection FROM (SELECT 1 AS witness FROM business.orders) q', ['rows_after_projection']),
                ('projected_slice_count','SELECT COUNT(*) AS sliced_rows FROM (SELECT 1 AS witness FROM business.orders LIMIT 7 OFFSET 2) q', ['sliced_rows']),
                ('projected_empty_count','SELECT COUNT(*) AS empty_rows FROM (SELECT 1 AS witness FROM business.orders WHERE user_id<0) q', ['empty_rows']),
                ('typed_empty_global','SELECT COUNT(*) AS row_count,SUM(amount::double precision) AS total FROM business.orders WHERE user_id<0', ['row_count','total']),
                ('typed_empty_grouped','SELECT user_id,COUNT(*) AS row_count FROM business.orders WHERE user_id<0 GROUP BY user_id ORDER BY user_id', ['user_id','row_count']),
                ('nested_empty_global','SELECT COUNT(*) AS evaluations FROM (SELECT COUNT(*) AS ignored FROM business.orders WHERE user_id<0) q', ['evaluations']),
                ('nested_global','SELECT COUNT(*) AS evaluations FROM (SELECT COUNT(*) AS ignored FROM business.orders) q', ['evaluations']),
                ('sourcefree_once','SELECT 42::bigint AS value,COUNT(*) AS evaluations FROM (VALUES (1::bigint)) q(witness)', ['value','evaluations']),
                ('sourcefree_scalar_one','SELECT (SELECT v FROM (VALUES (7::bigint)) t(v)) AS scalar_value', ['scalar_value']),
                ('sourcefree_scalar_empty','SELECT (SELECT v FROM (VALUES (7::bigint)) t(v) WHERE false) AS scalar_value', ['scalar_value']),
                ('sourcefree_exists','SELECT EXISTS(SELECT 1 FROM (VALUES (1::bigint)) t(v)) AS present,EXISTS(SELECT 1 FROM (VALUES (1::bigint)) t(v) WHERE false) AS absent', ['present','absent']),
                ('sourcefree_correlated_values','SELECT x.v,(SELECT y.v FROM (VALUES (1::bigint),(2::bigint)) y(v) WHERE y.v=x.v) AS matched FROM (VALUES (1::bigint),(2::bigint),(3::bigint)) x(v) ORDER BY x.v', ['v','matched']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-row-domains '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True)
                assert record['field_names']==names,(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-row-domains.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-row-domains '+name,flush=True)
            cardinality_sql='SELECT (SELECT v FROM (VALUES (1::bigint),(2::bigint)) t(v)) AS scalar_value'
            print('RUN physical-row-domains sourcefree_scalar_cardinality_error',flush=True)
            record=native_oracle(cardinality_sql,reference=cardinality_sql,error=('XX000','more than one row'))
            record.update(name='sourcefree_scalar_cardinality_error');records.append(record)
            print('PASS physical-row-domains sourcefree_scalar_cardinality_error',flush=True)
            (root/'physical-row-domains.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; row count without business-column demand, typed empty input and independent source-free evaluation'},indent=2)+'\n')
            print('PASS resident PG physical-row-domains',root)
            return
        if args.case=='distributed-generators':
            scenarios=[
                ('seed_rows','SELECT id,generate_series(1,3) AS v FROM business.items',True),
                ('seed_negative','SELECT id,generate_series(5,-2,-3) AS v FROM business.items',True),
                ('seed_expression','SELECT id,generate_series(CASE WHEN 1=1 THEN 2 ELSE 4 END,20,2) AS v FROM business.items',True),
                ('seed_expression_reverse','SELECT id,generate_series(20,COALESCE(NULL::integer,2),-3) AS v FROM business.items',True),
                ('wide_seeds','SELECT k,n,generate_series(1,2) AS v FROM (SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5) q',True),
                ('seed_empty','SELECT id,generate_series(5,1,1) AS v FROM business.items',True),
                ('seed_null','SELECT id,generate_series(NULL::bigint,3) AS v FROM business.items',True),
                ('constant','SELECT * FROM generate_series(1,29,2) AS t(v)',True),
                ('negative','SELECT * FROM generate_series(20,-5,-3) AS t(v)',True),
                ('ordinal','SELECT * FROM generate_series(3,29,2) WITH ORDINALITY AS t(v,n)',True),
                ('max_endpoint',"SELECT * FROM generate_series('9223372036854775803'::bigint,'9223372036854775807'::bigint) AS t(v)",True),
                ('min_endpoint',"SELECT * FROM generate_series('-9223372036854775808'::bigint,'-9223372036854775804'::bigint,1) AS t(v)",True),
                ('min_step',"SELECT * FROM generate_series('9223372036854775807'::bigint,'-9223372036854775808'::bigint,'-9223372036854775808'::bigint) AS t(v)",False),
                ('duplicate_seeds','SELECT id,generate_series(1,2) AS v FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q',True),
                ('count','SELECT COUNT(*) AS n,SUM(v) AS total FROM generate_series(1,29,2) AS t(v)',False),
                ('grouped','SELECT v%3 AS k,COUNT(*) AS n FROM generate_series(1,29,2) AS t(v) GROUP BY v%3',False),
            ]
            records=[];executions=set();workers=set()
            for name,sql,parallel in scenarios:
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off']
                described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
                if parallel:
                    result_stage=next(int(line.split()[1]) for line in described.splitlines() if line.startswith('result_stage '))
                    section=next(stage for stage in explain_stage_sections(described) if stage.startswith(str(result_stage)+' '))
                    assert explain_task_count(section)>=3,(name,described)
                output=execute_native(root/name,options)
                if name=='seed_rows':
                    handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                    executions.add((handle,observed_result_stage(options,output)))
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
                if name.startswith('seed_') or name in ('duplicate_seeds','wide_seeds'):
                    oracle=oracle.replace('generate_series(', 'unnest(generate_series(').replace(' AS v FROM', ') AS v FROM')
                expected=db.execute(oracle).fetchall()
                assert Counter(actual)==Counter(expected),(name,actual,expected)
                records.append({'name':name,'rows':len(actual),'parallel_result':parallel});print('PASS distributed-generators '+name,flush=True)
            overflow_sql = (
                "SELECT v + 1::bigint FROM generate_series("
                "'9223372036854775803'::bigint, '9223372036854775807'::bigint) AS t(v)"
            )
            saved = root / 'addition-overflow.bound'
            saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(overflow_sql)+')')[0][0])
            options = ['--native-query', saved, '--partitions', '3', '--aqe', 'off']
            explain_native(options)
            try:
                execute_native(root/'addition-overflow', options)
            except RuntimeError as failure:
                _, _, diagnostic = str(failure).partition('\n')
                expected_error = 'Overflow in addition of INT64 (9223372036854775807 + 1)'
                assert expected_error in diagnostic, str(failure)
            else:
                raise AssertionError('BIGINT addition lost its overflow error')
            records.append({'name': 'addition_overflow', 'error': expected_error})
            print('PASS distributed-generators addition_overflow', flush=True)
            deadline=time.monotonic()+5
            seen_stage_ids=set()
            while len(workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='candidate_output_published':
                            pair=(event.get('request_id'),event.get('stage_id'))
                            seen_stage_ids.add(pair)
                            if pair in executions:workers.add(event['worker_id'])
                assert len(workers)==2 or time.monotonic()<deadline,(workers,executions,seen_stage_ids)
                if len(workers)<2:time.sleep(.05)
            (root/'distributed-generator-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'workers':sorted(workers)},indent=2)+'\n')
            return
        if args.case=='distributed-limit':
            scenarios=[
                ('unordered','SELECT id,label FROM business.items LIMIT 4 OFFSET 3',False,True),
                ('unordered_past','SELECT id,label FROM business.items LIMIT 4 OFFSET 100',False,True),
                ('unordered_large','SELECT id,label FROM business.items LIMIT 100 OFFSET 2',False,True),
                ('sorted','SELECT id,amount FROM business.items ORDER BY amount DESC,id LIMIT 4 OFFSET 3',True,True),
                ('nulls','SELECT id,label FROM business.items ORDER BY label NULLS FIRST,id DESC LIMIT 7 OFFSET 2',True,True),
                ('duplicates','SELECT id FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q ORDER BY id LIMIT 9 OFFSET 3',True,True),
                ('middle_project','SELECT id+1 AS n,label FROM (SELECT * FROM business.items ORDER BY amount DESC,id) q WHERE id>3 ORDER BY n',True,False),
                ('offset_unordered','SELECT id,label FROM business.items OFFSET 3',False,False),
                ('offset_hidden','SELECT id FROM business.items ORDER BY label NULLS FIRST,id DESC OFFSET 7',True,False),
                ('offset_duplicates','SELECT id FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q ORDER BY id OFFSET 9',True,False),
                ('offset_grouped','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k OFFSET 2',True,False),
                ('offset_join','SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.id=b.id ORDER BY a.id DESC,b.id OFFSET 4',True,False),
                ('offset_non_equi','SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.id<b.id WHERE a.id<3 AND b.id<6 ORDER BY b.id DESC,a.id OFFSET 4',True,False),
                ('offset_middle_project','SELECT id,amount FROM (SELECT id,amount FROM business.items ORDER BY amount DESC,id) q WHERE id>3 OFFSET 4',True,False),
                ('join_after_offset','SELECT COUNT(*) FROM (SELECT a.id AS k FROM business.items a JOIN business.items c ON a.id=c.id WHERE a.id<21 OFFSET 1) q JOIN business.items b ON q.k=b.id WHERE b.id<21',True,False),
                ('zero_offset','SELECT id FROM business.items ORDER BY id OFFSET 0',True,False),
                ('null_offset','SELECT id FROM business.items ORDER BY id OFFSET NULL',True,False),
                ('empty_offset','SELECT id FROM business.items WHERE id<0 OFFSET 3',False,False),
                ('offset_nested','SELECT id FROM (SELECT id FROM business.items ORDER BY id DESC OFFSET 3) q ORDER BY id LIMIT 5 OFFSET 2',True,False),
                ('offset_only','SELECT id FROM business.items ORDER BY id OFFSET 3',True,False),
                ('offset_past','SELECT id FROM business.items ORDER BY id OFFSET 100',True,False),
                ('wide','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k LIMIT 3 OFFSET 1',True,True),
                ('empty','SELECT id FROM business.items WHERE id<0 LIMIT 3',False,False),
                ('zero','SELECT id FROM business.items LIMIT 0',False,False),
            ]
            records=[]; executions=set(); workers=set(); offset_inputs=set(); offset_workers=set()
            for name,sql,ordered,candidate in scenarios:
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off','--native-optimizer-rule','top-n=off']
                described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
                if name=='offset_nested':
                    assert 'range_boundaries pending execution-time sampling' in described and 'GlobalLimit -1, 3' in described,(name,described)
                elif candidate and ordered:
                    limit, offset = re.findall(r'\bLIMIT (\d+) OFFSET (\d+)\b', sql)[-1]
                    upper = int(limit) + int(offset)
                    local = re.compile(rf'(?m)^(?:region_topn node \d+|topn) local limit {upper} offset 0$')
                    assert any(explain_task_count(stage)>=3 and local.search(stage)
                               for stage in explain_stage_sections(described)),(name,described)
                elif candidate:
                    assert any('required_task_protocol '+str(version) in stage and explain_task_count(stage)>=3 for stage in explain_stage_sections(described) for version in (49,50)),(name,described)
                output=execute_native(root/name,options)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                if candidate or name in ('offset_unordered','offset_nested'):
                    actual_plan=observed_native_plan(options,output)
                    actual_stages=explain_stage_sections(actual_plan)
                    statistics=(root/name/'stage-statistics.txt').read_text()
                    stage_query={int(stage):identity for stage,identity in
                                 re.findall(r'(?m)^stage (\d+) query "([^"]+)" ',statistics)}
                    if name=='offset_unordered':
                        final=int(re.search(r'(?m)^result_stage (\d+)$',actual_plan)[1])
                        final_section=next(stage for stage in actual_stages if int(stage.split()[0])==final)
                        assert explain_task_count(final_section)==1,actual_plan
                        gather=[row for row in input_summaries(final_section) if row['kind']=='4' and int(row['shared_reads'])>0]
                        assert len(gather)==1,actual_plan
                        producer=int(gather[0]['producer_stage_id'])
                        producer_section=next(stage for stage in actual_stages if int(stage.split()[0])==producer)
                        assert explain_task_count(producer_section)>=3 and sum(int(row['source_records'])
                            for row in input_summaries(producer_section))>=3,actual_plan
                        offset_inputs.add((stage_query[producer],producer))
                    elif name=='offset_nested':
                        final_topn=re.compile(r'(?m)^(?:region_topn node \d+|topn) global limit 5 offset 2$')
                        final=int(re.search(r'(?m)^result_stage (\d+)$',actual_plan)[1])
                        by_id={int(stage.split()[0]):stage for stage in actual_stages}
                        assert explain_task_count(by_id[final])==1 and final_topn.search(by_id[final]),(name,actual_plan)
                        visited=set(); reachable_reads=set(); pending=[final]
                        while pending:
                            stage=pending.pop()
                            if stage in visited:continue
                            visited.add(stage)
                            for row in input_summaries(by_id[stage]):
                                if int(row['exchange'])==0:continue
                                producer=int(row['producer_stage_id'])
                                reachable_reads.add((producer,int(row['exchange'])))
                                pending.append(producer)
                        assert any(re.search(rf'(?m)^exchange {exchange} output_port \d+ kind 3 buckets 3\b',by_id[producer])
                                   for producer,exchange in reachable_reads),(name,actual_plan)
                    elif candidate:
                        matches=[stage for stage in actual_stages if explain_task_count(stage)>=3 and
                                 (local.search(stage) if ordered else any('required_task_protocol '+str(version) in stage
                                                                         for version in (49,50)))]
                        assert matches,(name,actual_plan)
                        candidate_stages=[int(stage.split()[0]) for stage in matches]
                        executions.update((stage_query[stage],stage) for stage in candidate_stages)
                actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
                expected=db.execute(oracle).fetchall()
                if ordered:
                    assert actual==expected,(name,actual,expected)
                else:
                    assert len(actual)==len(expected),(name,actual,expected)
                    available=db.execute('SELECT id,label FROM read_parquet('+literal(typed)+')').fetchall() if len(actual) and len(actual[0])==2 else db.execute('SELECT id FROM read_parquet('+literal(typed)+')').fetchall()
                    for row in actual:
                        assert row in available,(name,row)
                        available.remove(row)
                records.append({'name':name,'rows':len(actual),'candidate':candidate});print('PASS distributed-limit '+name,flush=True)
            deadline=time.monotonic()+5
            while len(workers)<2 or len(offset_workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='candidate_output_published' and (event.get('query_id'),event.get('stage_id')) in executions:
                            workers.add(event['worker_id'])
                        if event.get('event')=='candidate_output_published' and (event.get('query_id'),event.get('stage_id')) in offset_inputs:
                            offset_workers.add(event['worker_id'])
                assert (len(workers)==2 and len(offset_workers)==2) or time.monotonic()<deadline,(workers,offset_workers)
                if len(workers)<2 or len(offset_workers)<2:time.sleep(.05)
            (root/'distributed-limit-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'candidate_workers':sorted(workers),'offset_input_workers':sorted(offset_workers)},indent=2)+'\n')
            return
        if args.case=='distributed-order':
            from rpc_fixture import observe_queries
            scenarios=[
                ('multi','SELECT id,amount FROM business.items ORDER BY amount DESC,id',None),
                ('hidden','SELECT label FROM business.items ORDER BY amount DESC,id',None),
                ('text','SELECT id,label FROM business.items ORDER BY label DESC NULLS LAST,id',None),
                ('nullable_peers','SELECT label,active FROM business.items '
                 'ORDER BY label DESC NULLS LAST,active ASC NULLS FIRST',None),
                ('computed','SELECT id+17 AS v FROM business.items ORDER BY id%5 DESC,id',None),
                ('all_null','SELECT id,label FROM business.items WHERE id%5=0 ORDER BY label NULLS LAST,id DESC',None),
                ('empty','SELECT id FROM business.items WHERE id<0 ORDER BY id',None),
                ('wide','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k',None),
                ('hidden_decimal','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY CAST(SUM(amount) AS numeric(38,0)) DESC,id%5',None),
                ('hidden_wide','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY SUM(amount) DESC,id%5',None),
                ('boolean','SELECT id,active FROM business.items ORDER BY active NULLS FIRST,id DESC',None),
                ('date','SELECT id,day FROM business.items ORDER BY day DESC,id',None),
                ('floating',"SELECT id,CASE WHEN id%5=0 THEN NULL::double precision WHEN id%5=1 THEN 'NaN'::double precision WHEN id%5=2 THEN '-Infinity'::double precision WHEN id%5=3 THEN 'Infinity'::double precision ELSE '-0'::double precision END AS x FROM business.items ORDER BY x NULLS FIRST,id",None),
                ('duplicates','SELECT id FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q ORDER BY id DESC',None),
            ]
            records=[]
            for name,sql,reference in scenarios:
                record=native_oracle(sql,ordered=True,reference=reference)
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off']
                described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
                output=execute_native(root/name,options)
                sampled='range_boundaries pending execution-time sampling' in described
                if sampled:
                    _,_,policy=native_request(options)
                    address,_=policy_master(policy)
                    handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                    observations=observe_queries(address)
                    assert handle in observations,(name,handle,list(observations))
                    described=observations[handle].execution_plan
                    (root/(name+'-executed-plan.txt')).write_text(described)
                if name!='empty':
                    scopes=[tuple(map(int,line.split()[1::2])) for line in described.splitlines() if line.startswith('format ')]
                    # Partial Bounds may be fused with the shared source into a multi-output region.
                    # Final Bounds still consumes the complete gathered summaries in Single.
                    # Local Sort may be fused with its retained projection in the
                    # result execution region. Native contract tests inspect the
                    # leaf; this entry point checks Range wiring and actual order.
                    result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
                    fused_result=f'stage {result_stage} native_fragment\nformat 26 scope 0\n' in described
                    # Sampling runs as a preparation Job; the final graph has its
                    # sealed Range exchange but does not contain the bounds stages.
                    if sampled:
                        ranges=[shlex.split(line) for line in described.splitlines()
                                if line.startswith('exchange ') and ' kind 3 ' in line]
                        assert ranges and all(f'exchange {edge[1]} ' in described.split(f'stage {result_stage} native_fragment\n',1)[1]
                                              for edge in ranges),(name,described)
                    else:
                        assert any(fmt in (19,33,52) and scope==0 for fmt,scope in scopes),(name,described)
                    assert any(scope==10 for _,scope in scopes) and (any(scope==11 for _,scope in scopes) or fused_result),(name,described)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                expected=db.execute((reference or sql).replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                assert len(actual)==len(expected) and all(len(row)==len(other) and all(
                    a==b or (isinstance(a,float) and isinstance(b,float) and math.isnan(a) and math.isnan(b))
                    for a,b in zip(row,other)) for row,other in zip(actual,expected)),(name,actual,expected)
                records.append(record);print('PASS distributed-order '+name,flush=True)
            (root/'distributed-order-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'workers':2},indent=2)+'\n')
            return
        if args.case=='distributed-topn':
            scenarios=[
                ('basic','SELECT id,amount FROM business.items ORDER BY amount DESC,id LIMIT 4 OFFSET 3',None),
                ('hidden_key','SELECT label FROM business.items ORDER BY amount DESC,id LIMIT 5 OFFSET 2',None),
                ('computed_key','SELECT id,label FROM business.items ORDER BY id%5 DESC,id LIMIT 4 OFFSET 3',None),
                ('nulls_first','SELECT id,label FROM business.items ORDER BY label NULLS FIRST,id DESC LIMIT 7 OFFSET 2',None),
                ('nulls_last','SELECT id,label FROM business.items ORDER BY label DESC NULLS LAST,id LIMIT 6 OFFSET 4',None),
                ('floating',"SELECT id,CASE WHEN id%4=0 THEN NULL::double precision WHEN id%4=1 THEN 'NaN'::double precision WHEN id%4=2 THEN '-0'::double precision ELSE '0'::double precision END AS x FROM business.items ORDER BY x NULLS FIRST,id LIMIT 18 OFFSET 3",None),
                ('offset_past','SELECT id FROM business.items ORDER BY id LIMIT 4 OFFSET 100',None),
                ('large_limit','SELECT id FROM business.items ORDER BY id LIMIT 100 OFFSET 2',None),
                ('empty','SELECT id FROM business.items WHERE id<0 ORDER BY id LIMIT 3',None),
                ('zero','SELECT id FROM business.items ORDER BY id LIMIT 0',None),
                ('duplicate_bag','SELECT id,amount FROM (SELECT id,amount FROM business.items UNION ALL SELECT id,amount FROM business.items) q ORDER BY amount DESC,id LIMIT 9 OFFSET 3',None),
                ('join','SELECT l.id,r.amount FROM business.items l JOIN business.items r ON l.id=r.id ORDER BY r.amount DESC,l.id LIMIT 4 OFFSET 2',None),
                ('distinct','SELECT DISTINCT id%7 AS k FROM business.items ORDER BY k DESC LIMIT 3 OFFSET 2',None),
                ('set','(SELECT id FROM business.items EXCEPT ALL SELECT id FROM business.items WHERE id%3=0) ORDER BY id DESC LIMIT 5 OFFSET 2',None),
                ('ties_cross_peer_boundary',
                 'SELECT label FROM business.items ORDER BY label NULLS FIRST OFFSET 4 ROWS FETCH FIRST 2 ROWS WITH TIES',
                 'SELECT label FROM (SELECT label,row_number() OVER (ORDER BY label NULLS FIRST) AS rn,'
                 'rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items) q '
                 'WHERE rn>4 AND r<=6 ORDER BY label NULLS FIRST'),
                ('wide_aggregate','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k LIMIT 3 OFFSET 1',None),
                ('hidden_wide_sort','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY SUM(amount) DESC,id%5',None),
                ('hidden_wide_aggregate','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY SUM(amount) DESC,id%5 LIMIT 3 OFFSET 1',None),
                ('deferred_case','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 2',None),
                ('deferred_nested','SELECT v FROM (SELECT id,CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items) q ORDER BY id LIMIT 2',None),
                ('deferred_computed_key','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id+1 LIMIT 2',None),
                ('deferred_reordered','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v,id+10 AS n FROM business.items ORDER BY id LIMIT 2',None),
                ('deferred_desc','SELECT CASE WHEN id>=21 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id DESC LIMIT 2',None),
                ('deferred_empty','SELECT CASE WHEN id<0 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items WHERE id<0 ORDER BY id LIMIT 2',None),
                ('deferred_case_zero','SELECT CASE WHEN id<0 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 0',None),
                ('deferred_case_offset','SELECT CASE WHEN id<3 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 2 OFFSET 1',None),
                ('hidden_decimal_aggregate','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY CAST(SUM(amount) AS numeric(38,0)) DESC,id%5 LIMIT 3 OFFSET 1',None),
                ('wide_window','SELECT id,SUM(amount) OVER (PARTITION BY label ORDER BY id) AS n FROM business.items ORDER BY id DESC LIMIT 4 OFFSET 2',None),
                ('nested','SELECT * FROM (SELECT id,amount FROM business.items ORDER BY amount DESC,id LIMIT 8 OFFSET 2) q ORDER BY id LIMIT 3 OFFSET 1',None),
                ('window_consumer','SELECT id,COUNT(*) OVER (PARTITION BY id%2) AS n FROM (SELECT id FROM business.items ORDER BY id DESC LIMIT 7 OFFSET 2) q ORDER BY id',None),
                ('ties_aliases','SELECT label AS a,label AS b FROM business.items ORDER BY b NULLS FIRST OFFSET 2 ROWS FETCH FIRST 2 ROWS WITH TIES',
                 'SELECT label AS a,label AS b FROM (SELECT label,row_number() OVER (ORDER BY label NULLS FIRST) AS rn,rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items) q WHERE rn>2 AND r<=4 ORDER BY b NULLS FIRST'),
                ('ties_multikey','SELECT label,id%3 AS g FROM business.items ORDER BY label NULLS FIRST,g DESC OFFSET 2 ROWS FETCH FIRST 3 ROWS WITH TIES',
                 'SELECT label,g FROM (SELECT label,id%3 AS g,row_number() OVER (ORDER BY label NULLS FIRST,id%3 DESC) AS rn,rank() OVER (ORDER BY label NULLS FIRST,id%3 DESC) AS r FROM business.items) q WHERE rn>2 AND r<=5 ORDER BY label NULLS FIRST,g DESC'),
                ('ties_desc','SELECT label FROM business.items ORDER BY label DESC NULLS LAST FETCH FIRST 2 ROWS WITH TIES',
                 'SELECT label FROM (SELECT label,rank() OVER (ORDER BY label DESC NULLS LAST) AS r FROM business.items) q WHERE r<=2 ORDER BY label DESC NULLS LAST'),
                ('ties_empty','SELECT label FROM business.items WHERE id<0 ORDER BY label FETCH FIRST 2 ROWS WITH TIES',
                 'SELECT label FROM business.items WHERE id<0 ORDER BY label'),
                ('ties','SELECT label FROM business.items ORDER BY label NULLS FIRST OFFSET 2 ROWS FETCH FIRST 2 ROWS WITH TIES',
                 'SELECT label FROM (SELECT label,row_number() OVER (ORDER BY label NULLS FIRST) AS rn,rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items) q WHERE rn>2 AND r<=4 ORDER BY label NULLS FIRST'),
            ]
            # Payload deferral must not hide errors in selected rows or keys.
            for name,sql in [
                ('selected_case_error','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 3'),
                ('order_case_error','SELECT id FROM business.items ORDER BY CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END LIMIT 2'),
            ]:
                _,errors,_,_=client.query(sql)
                assert errors and 'Could not convert string' in errors[0]['M'],(name,errors)
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                for mode in ['on','off','sort','sort_off']:
                    options=['--native-query',saved,'--partitions','3','--native-optimizer-rule','distributed-topn='+('on' if mode in ('on','sort') else 'off')]
                    if mode in ('sort','sort_off'):options+=['--native-optimizer-rule','top-n=off']
                    try:execute_native(root/(name+'-'+mode),options)
                    except RuntimeError as error:assert 'Could not convert string' in str(error),(name,mode,error)
                    else:raise AssertionError((name,mode,'required evaluation error was hidden'))
                    print('PASS distributed-topn '+name+' '+mode,flush=True)
            records=[];executions=set();workers=set()
            for name,sql,reference in scenarios:
                record=native_oracle(sql,ordered=True,reference=reference)
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                oracle=(reference or sql).replace('business.items','read_parquet('+literal(typed)+')')
                for mode in (['on','off','sort','sort_off'] if name.startswith(('deferred_','hidden_wide_')) else ['on','off']):
                    options=['--native-query',saved,'--partitions','3','--aqe','off','--native-optimizer-rule','distributed-topn='+('on' if mode in ('on','sort') else 'off')]
                    if mode in ('sort','sort_off'):options+=['--native-optimizer-rule','top-n=off']
                    described=explain_native(options);(root/(name+'-'+mode+'-plan.txt')).write_text(described)
                    output=execute_native(root/(name+'-'+mode),options)
                    result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                    actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                    expected=db.execute(oracle).fetchall()
                    assert len(actual)==len(expected) and all(len(row)==len(other) and all(
                        a==b or (isinstance(a,float) and isinstance(b,float) and math.isnan(a) and math.isnan(b))
                        for a,b in zip(row,other)) for row,other in zip(actual,expected)),(name,mode,actual,expected)
                    if name=='basic' and mode=='on':
                        handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                        actual_plan=observed_native_plan(options,output)
                        counts=explain_task_counts(actual_plan)
                        candidates={stage for stage in source_stages(actual_plan) if counts[stage]>=3}
                        assert len(candidates)==1,actual_plan
                        source_stage=next(iter(candidates))
                        executions.add((handle,source_stage))
                records.append(record);print('PASS distributed-topn '+name,flush=True)
            deadline=time.monotonic()+5
            while len(workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in executions:
                            workers.add(event['worker_id'])
                assert len(workers)==2 or time.monotonic()<deadline,workers
                if len(workers)<2:time.sleep(.05)
            (root/'distributed-topn-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'map_workers':sorted(workers),'distributed_topn':['on','off'],'sort_fallback_scenarios':[name for name,_,_ in scenarios if name.startswith(('deferred_','hidden_wide_'))],'required_errors':['selected_case_error','order_case_error']},indent=2)+'\n')
            return
        if args.case=='distributed-aggregates':
            aggregate="count(*) AS n,count(amount) AS nn,sum(amount) AS total,avg(amount) AS mean,min(label) AS lo,max(label) AS hi,bool_and(active) AS a,bool_or(active) AS o"
            statistics="stddev_pop(amount::double precision) AS sd,var_samp(amount::double precision) AS va,corr(amount::double precision,id::double precision) AS co,covar_pop(amount::double precision,id::double precision) AS cv"
            scenarios=[
                ('global','SELECT '+aggregate+' FROM business.items'),
                ('grouped','SELECT label,'+aggregate+' FROM business.items GROUP BY label'),
                ('computed_groups','SELECT id%4 AS k,active,'+aggregate+' FROM business.items GROUP BY id%4,active'),
                ('decimal', 'SELECT active,sum(amount::numeric(20,2)) AS n,avg(amount::numeric(20,2)) AS a FROM business.items GROUP BY active'),
                ('statistics','SELECT label,'+statistics+' FROM business.items GROUP BY label'),
                ('filtered',"SELECT label,count(*) FILTER (WHERE id%2=0) AS n,sum(amount) FILTER (WHERE active) AS total,avg(amount) FILTER (WHERE false) AS mean FROM business.items GROUP BY label"),
                ('empty','SELECT '+aggregate+' FROM business.items WHERE id<0'),
                ('empty_grouped','SELECT label,'+aggregate+' FROM business.items WHERE id<0 GROUP BY label'),
                ('nulls','SELECT active,sum(NULL::bigint) AS n,avg(NULL::double precision) AS mean,bool_or(NULL::boolean) AS b FROM business.items GROUP BY active'),
                ('single_distinct','SELECT label,count(DISTINCT amount) AS n,sum(DISTINCT amount) AS total FROM business.items GROUP BY label'),
                ('multi_distinct','SELECT label,count(DISTINCT amount) AS n,count(DISTINCT id%4) AS m,sum(amount) AS total FROM business.items GROUP BY label'),
                ('distinct_filter','SELECT active,count(DISTINCT amount) FILTER (WHERE id%2=0) AS n,avg(amount) AS mean FROM business.items GROUP BY active'),
                ('rollup','SELECT label,active,CAST(GROUPING(label,active) AS BIGINT) AS g,sum(amount) AS total,count(*) AS n FROM business.items GROUP BY ROLLUP(label,active)'),
                ('cube','SELECT label,active,CAST(GROUPING(label,active) AS BIGINT) AS g,sum(amount) AS total FROM business.items GROUP BY CUBE(label,active)'),
                ('repeated_sets','SELECT label,CAST(GROUPING(label) AS BIGINT) AS g,sum(amount) AS total,count(*) AS n FROM business.items GROUP BY GROUPING SETS ((label),(),(label),())'),
                ('empty_sets','SELECT label,CAST(GROUPING(label) AS BIGINT) AS g,sum(amount) AS total,count(*) AS n FROM business.items WHERE id<0 GROUP BY GROUPING SETS ((label),(),())'),
                ('group_only','SELECT label,active FROM business.items GROUP BY label,active'),
                ('having','SELECT label,sum(amount) AS n FROM business.items GROUP BY label HAVING count(*)>2'),
                ('nested','SELECT active,sum(n) AS n FROM (SELECT label,active,count(*) AS n FROM business.items GROUP BY label,active) q GROUP BY active'),
                ('wide_result_reordered',
                 'SELECT total AS first_total,active,total AS second_total FROM '
                 '(SELECT active,SUM(9223372036854775807::bigint-amount) AS total '
                 'FROM business.items GROUP BY active) q'),
                ('window_consumer','SELECT label,count(*) OVER (PARTITION BY active) AS groups,sum(amount) AS total FROM business.items GROUP BY label,active'),
            ]
            records=[];map_executions=set();map_workers=set()
            for name,sql in scenarios:
                record=native_oracle(sql,ordered=False,floating_tolerance=1e-10)
                if name=='wide_result_reordered':
                    assert record['field_names']==['first_total','active','second_total'],record
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
                for mode in ['on','off']:
                    options=['--native-query',saved,'--partitions','3','--aqe','off','--state-aggregates',mode]
                    # An ungrouped Complete aggregate still cannot gather raw
                    # multi-partition input. Expanded grouping sets have actual
                    # grouping keys, including the synthetic grouping identity.
                    rejected_off = {
                        'global': 'native global Complete aggregate would gather input rows into one task',
                        'empty': 'native global Complete aggregate would gather input rows into one task',
                    }
                    if mode == 'off' and name in rejected_off:
                        explain_native(options, expected_error=rejected_off[name])
                        if name == 'global':
                            single = options.copy()
                            single[single.index('--partitions')+1] = '1'
                            explain_native(single)
                            output = execute_native(root/'global-off-single',single)
                            result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                            assert db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall() == db.execute(oracle).fetchall()
                            print('PASS distributed aggregate Complete on existing single-partition input',flush=True)
                        continue
                    described=explain_native(options);(root/(name+'-'+mode+'-plan.txt')).write_text(described)
                    output=execute_native(root/(name+'-'+mode),options)
                    if mode == 'off' and name in ('rollup', 'cube', 'repeated_sets', 'empty_sets'):
                        actual_plan = observed_native_plan(options, output)
                        (root/(name+'-off-observed-plan.txt')).write_text(actual_plan)
                        exchanges = [line for line in actual_plan.splitlines() if line.startswith('exchange ')]
                        assert any(' kind 0 buckets 3 ' in line for line in exchanges), actual_plan
                        assert all(' kind 2 ' not in line for line in exchanges), actual_plan
                        counts = explain_task_counts(actual_plan)
                        assert any(counts[stage] >= 3 for stage in source_stages(actual_plan)), actual_plan
                    if name=='global' and mode=='on':
                        handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                        actual_plan=observed_native_plan(options,output)
                        counts=explain_task_counts(actual_plan)
                        candidates={stage for stage in source_stages(actual_plan) if counts[stage]>=3}
                        assert len(candidates)==1,actual_plan
                        source_stage=next(iter(candidates))
                        map_executions.add((handle,source_stage))

                    result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                    actual='SELECT * FROM read_parquet('+literal(result)+')'
                    actual_rows=db.execute(actual).fetchall();reference=db.execute(oracle)
                    kinds=[str(field[1]) for field in reference.description];expected_rows=reference.fetchall()
                    # Floating state merging may change rounding; compare using
                    # the same tolerant row matching as the public PG oracle.
                    assert len(actual_rows)==len(expected_rows),(name,mode,actual_rows,expected_rows)
                    remaining=list(expected_rows)
                    for row in actual_rows:
                        match=next((i for i,expected in enumerate(remaining) if len(row)==len(expected) and all(
                            a==b or (kind in ('FLOAT','DOUBLE') and isinstance(a,float) and isinstance(b,float) and
                                     math.isclose(float(a),float(b),rel_tol=1e-10,abs_tol=1e-10))
                            for a,b,kind in zip(row,expected,kinds))),None)
                        assert match is not None,(name,mode,row,remaining)
                        remaining.pop(match)
                records.append(record);print('PASS distributed-aggregates '+name,flush=True)
            deadline=time.monotonic()+5
            while len(map_workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in map_executions:
                            map_workers.add(event['worker_id'])
                assert len(map_workers)==2 or time.monotonic()<deadline,map_workers
                if len(map_workers)<2:time.sleep(.05)
            (root/'distributed-aggregate-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'map_workers':sorted(map_workers),'state_switch':['on','off']},indent=2)+'\n')
            return
        if args.case=='distributed-subqueries':
            # The five correlation keys produce mixed, NULL-only, non-NULL,
            # non-NULL, and empty input domains respectively.
            any_probe='CASE WHEN o.active IS NULL THEN NULL::bigint ELSE o.amount END'
            quantified_input=(
                'SELECT CASE WHEN i.id<2 THEN NULL::bigint ELSE i.amount END '
                'FROM business.items i WHERE i.id%5=o.id%5 AND (i.id<4 OR i.id=5)'
            )
            scenarios=[
                ('correlated_any_domains',f'SELECT o.id,{any_probe} = ANY ({quantified_input}) AS m FROM business.items o'),
                ('correlated_not_in_domains',f'SELECT o.id,{any_probe} NOT IN ({quantified_input}) AS m FROM business.items o'),
                ('mark_null',"SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<9) AS m FROM business.items o"),
                ('mark_empty',"SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<0) AS m FROM business.items o"),
                ('correlated_mark',"SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id%4=o.id%4) AS m FROM business.items o"),
                ('correlated_not_in',"SELECT o.id FROM business.items o WHERE o.active NOT IN (SELECT i.active FROM business.items i WHERE i.id%4=o.id%4)"),
                ('single',"SELECT o.id,(SELECT i.amount FROM business.items i WHERE i.id=o.id) AS n FROM business.items o"),
                ('count_empty',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.id<o.id) AS n FROM business.items o"),
                ('nullable_domain',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.active IS NOT DISTINCT FROM o.active) AS n FROM business.items o"),
                ('multiple_keys',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.active IS NOT DISTINCT FROM o.active AND i.id%3=o.id%3) AS n FROM business.items o"),
                ('wide_state',"SELECT o.id,(SELECT sum(i.amount) FROM business.items i WHERE i.id%3=o.id%3) AS n FROM business.items o"),
                ('scalar_global',"SELECT o.id,(SELECT max(i.amount) FROM business.items i) AS n FROM business.items o"),
                ('nested',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.id%3=o.id%3 AND i.active IN (SELECT j.active FROM business.items j WHERE j.id%2=i.id%2)) AS n FROM business.items o"),
            ]
            # A complete GROUP BY gives the outer relation three real Hash
            # partitions even though the small fixture is one Parquet row group.
            outer='(SELECT id,amount,active FROM business.items GROUP BY id,amount,active) o'
            scenarios=[(name,sql.replace('FROM business.items o','FROM '+outer)) for name,sql in scenarios]
            scenarios.append(('duplicate_outer', 'SELECT o.id,o.active IN (SELECT i.active FROM business.items i) AS m FROM (SELECT id,active FROM business.items UNION ALL SELECT id,active FROM business.items) o'))
            marked='SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<9) AS m FROM '+outer
            scenarios.extend([
                ('consumer_group','SELECT m,count(*) AS n FROM ('+marked+') q GROUP BY m'),
                ('consumer_distinct','SELECT DISTINCT m FROM ('+marked+') q'),
                ('consumer_window','SELECT id,row_number() OVER (ORDER BY id) AS n FROM ('+marked+') q WHERE m IS NOT FALSE'),
                ('consumer_union','('+marked+') UNION ALL ('+marked+')'),
                ('consumer_intersect','('+marked+') INTERSECT ('+marked+')'),
            ])
            records=[];executions=set();executed_workers=set()
            mixed_cardinality_sql=(
                'SELECT o.id,(SELECT i.amount FROM business.items i '
                'WHERE i.id%5=o.id%5 AND (i.id<4 OR i.id=5)) AS n FROM '+outer)
            bounded_cardinality_sql=mixed_cardinality_sql.replace('(i.id<4 OR i.id=5)','i.id<4')
            record=native_oracle(bounded_cardinality_sql,ordered=False)
            scalar_bound=root/'scalar-zero-or-one.bound'
            scalar_bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(bounded_cardinality_sql)+')')[0][0])
            scalar_plan=explain_native(['--native-query',scalar_bound,'--partitions','3','--aqe','off'])
            scalar_result=int(next(line.split()[1] for line in scalar_plan.splitlines() if line.startswith('result_stage ')))
            assert explain_task_counts(scalar_plan)[scalar_result]==3,scalar_plan
            # The root can be fused into a Region, so inspect its actual
            # outer Shuffle and complete broadcast inputs in the public plan.
            result_section=scalar_plan.split(f'\nstage {scalar_result} native_fragment\n',1)[1].split('\nstage ',1)[0]
            assert re.search(r'(?m)^input_summary port \d+ kind 2 exchange [1-9]\d* ',result_section),scalar_plan
            assert re.search(r'(?m)^input_summary port \d+ kind 3 exchange [1-9]\d* ',result_section),scalar_plan
            record.update(name='scalar_zero_or_one');records.append(record)
            print('PASS distributed-subqueries scalar_zero_or_one',flush=True)
            record=native_oracle(mixed_cardinality_sql,error=('XX000','more than one row'))
            record.update(name='mixed_scalar_cardinality');records.append(record)
            print('PASS distributed-subqueries mixed_scalar_cardinality',flush=True)
            mark_controls=[
                ('outer_grouping_without_mark','SELECT o.id,o.amount,o.active FROM '+outer),
                ('mark_without_outer_grouping',
                 'SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<9) AS m FROM business.items o'),
                ('mark_integer',
                 'SELECT o.id,o.amount IN (SELECT i.amount FROM business.items i WHERE i.id<9) AS m FROM '+outer),
            ]
            for name,sql in mark_controls:
                record=native_oracle(sql,ordered=False)
                record.update(name=name);records.append(record)
                print('PASS distributed-subqueries '+name,flush=True)
            for name,sql in scenarios:
                record=native_oracle(sql,ordered=False)
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off']
                job=root/(name+'-execution')
                if name=='scalar_global':
                    explain_native(options, expected_error="subquery requires the query's preparation Job executor")
                    output=execute_native(job, options)
                    described=observed_native_plan(options, output)
                else:
                    described=explain_native(options)
                    output=execute_native(job, options)
                    if name=='consumer_window':
                        described=observed_native_plan(options, output)
                (root/(name+'-plan.txt')).write_text(described)
                result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
                task_counts=explain_task_counts(described)
                expected_parts=2 if name=='duplicate_outer' else 6 if name=='consumer_union' else 3
                distributed_stage=result_stage
                if name=='consumer_window':
                    # The unpartitioned Window consumes the parallel subquery
                    # output through its required Single Gather.
                    sections={int(stage.split()[0]):stage for stage in explain_stage_sections(described)}
                    gather=list(input_summaries(sections[result_stage]))
                    assert task_counts[result_stage]==1 and len(gather)==1 and gather[0]['kind']=='4',described
                    distributed_stage=int(gather[0]['producer_stage_id'])
                    exchange_id=gather[0]['exchange']
                    assert any(line.startswith(f'exchange {exchange_id} ') and ' kind 2 buckets 1 ' in line
                               for line in sections[distributed_stage].splitlines()),described
                assert task_counts[distributed_stage]==expected_parts,(name,described)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                actual='SELECT * FROM read_parquet('+literal(result)+')'
                difference='(('+actual+') EXCEPT ALL ('+oracle+')) UNION ALL (('+oracle+') EXCEPT ALL ('+actual+'))'
                assert db.execute(difference).fetchall()==[],(name,result)
                handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                if name!='consumer_window':
                    distributed_stage=observed_result_stage(options,output)
                executions.add((handle,distributed_stage))
                record.update(name=name,partitions=task_counts[result_stage],distributed_partitions=expected_parts);records.append(record)
                print('PASS distributed-subqueries '+name,flush=True)
            error_sql=('SELECT o.id,(SELECT i.amount FROM business.items i WHERE i.id%2=o.id%2) FROM '+outer)
            native_oracle(error_sql,error=('XX000','more than one row'))
            saved=root/'cardinality-error.bound';saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(error_sql)+')')[0][0])
            options=['--native-query',saved,'--partitions','3','--aqe','off']
            described=explain_native(options)
            result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
            count=explain_task_counts(described)[result_stage]
            assert count==3,described
            try:execute_native(root/'cardinality-error-execution',options)
            except RuntimeError as failure:assert 'more than one row' in str(failure).lower(),str(failure)
            else:raise AssertionError('partitioned scalar subquery lost its multiple-row error')
            # Scalar-domain separation must agree with the pinned engine even
            # when an outer filter/CASE/Limit does not consume its scalar value.
            scalar_boundary_cases = [
                ('scalar_filter_group', 'SELECT o.id,sum(o.amount::double precision) FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1) GROUP BY o.id'),
                ('scalar_checked_projection', 'SELECT o.id,o.amount::numeric(1,0) FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
                ('scalar_unreached_projection', 'SELECT o.id,o.amount::numeric(1,0) FROM business.items o WHERE o.id%31=30 AND o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
                ('scalar_checked_join', 'SELECT o.id FROM business.items o JOIN business.items j ON o.id=j.id AND o.amount::numeric(38,2)*1.1>j.amount WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
                ('scalar_matched_overflow', 'SELECT o.id FROM business.items o JOIN business.items j ON o.id=j.id AND o.amount::numeric(38,2)*999999999999999999999999999999999999.99>j.amount WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
                ('scalar_zero', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id<0)'),
                ('scalar_null', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT NULL::integer FROM business.items i WHERE i.id=1)'),
                ('scalar_duplicate_error', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT 1 FROM business.items i WHERE i.id<3)'),
                ('scalar_filtered_error', 'SELECT o.id FROM business.items o WHERE o.id%31=30 AND o.id=(SELECT i.id FROM business.items i WHERE i.id<3)'),
                ('scalar_case_demand', 'SELECT CASE WHEN o.id%31=30 THEN (SELECT i.id FROM business.items i WHERE i.id<3) ELSE 0 END FROM business.items o'),
                ('scalar_zero_demand', 'SELECT o.id,(SELECT i.id FROM business.items i WHERE i.id<3) FROM business.items o LIMIT 0'),
                ('scalar_finite_input', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id<3 LIMIT 1)'),
                ('scalar_unmatched_checked_join', 'SELECT o.id FROM business.items o JOIN business.items j ON o.id=j.id+1000 AND o.amount::numeric(38,2)*999999999999999999999999999999999999.99>j.amount WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
            ]
            for name,sql in scalar_boundary_cases:
                reference=sql.replace('business.items','read_parquet('+literal(typed)+')')
                expected_error=None
                reference_error=None
                try:db.execute(reference).fetchall()
                except duckdb.Error as failure:
                    message=str(failure).lower()
                    expected=next((text for text in ('more than one row','could not cast','overflow') if text in message),None)
                    assert expected is not None,(name,str(failure))
                    if expected=='more than one row':
                        expected_error=('21000','SCALAR_SUBQUERY_TOO_MANY_ROWS')
                        reference_error=expected
                    else:
                        expected_error=('XX000',expected)
                if name=='scalar_unmatched_checked_join':
                    saved=root/'scalar-unmatched.bound'
                    saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    audit=[]
                    for mode in ('off','on'):
                        options=['--native-query',saved,'--partitions','3','--aqe','off',
                                 '--native-optimizer-rule','closed-input-pushdown='+mode]
                        try:
                            output=execute_native(root/('scalar-unmatched-'+mode),options)
                            (root/('scalar-unmatched-'+mode+'-plan.txt')).write_text(observed_native_plan(options,output))
                            audit.append({'mode':mode,'error':None})
                        except RuntimeError as failure:audit.append({'mode':mode,'error':str(failure)})
                    (root/'scalar-unmatched-audit.json').write_text(json.dumps(audit,indent=2))
                    assert all(x['error'] is None for x in audit),(name,audit,str(root))
                record=native_oracle(sql,ordered=False,error=expected_error,reference_error=reference_error)
                record.update(name=name);records.append(record)
                print('PASS distributed-subqueries '+name,flush=True)
            deadline=time.monotonic()+5
            while len(executed_workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in executions:
                            executed_workers.add(event['worker_id'])
                assert len(executed_workers)==2 or time.monotonic()<deadline,(executed_workers,sorted(executions))
                if len(executed_workers)<2:time.sleep(.05)
            (root/'distributed-subquery-acceptance.json').write_text(json.dumps({'scenarios':records,'executed_workers':sorted(executed_workers)},indent=2)+'\n')
            return
        if args.case=='distributed-set-ops':
            base='SELECT id%5 AS k,label AS s,active AS b FROM business.items'
            left=base+' UNION ALL '+base+' WHERE id<7'
            right=base+' WHERE id<17'
            empty=base+' WHERE id<0'
            floating="SELECT CASE WHEN id%3=0 THEN '-0'::double precision WHEN id%3=1 THEN '0'::double precision ELSE 'NaN'::double precision END AS k,active AS b FROM business.items"
            joined=(
                'SELECT l.id%5 AS k,l.label AS s FROM business.items l '
                'JOIN business.items r ON l.id%5=r.id%5 WHERE l.id<7 AND r.id<12'
            )
            grouped='SELECT label,active,COUNT(*) AS n FROM business.items'
            scenarios=[
                ('distinct_nullable','SELECT DISTINCT label,active FROM business.items',True),
                ('distinct_computed',"SELECT DISTINCT id%5 AS k,COALESCE(label,'') AS s FROM business.items",True),
                ('distinct_collision','SELECT DISTINCT 0 AS k,id%5 AS v FROM business.items',True),
                ('distinct_float','SELECT DISTINCT * FROM ('+floating+') f',True),
                ('wide_window_distinct','SELECT DISTINCT label,SUM(amount) OVER (PARTITION BY label ORDER BY id) AS n FROM business.items',True),
            ]
            for operation in ['EXCEPT','EXCEPT ALL','INTERSECT','INTERSECT ALL']:
                scenarios.append((operation.lower().replace(' ','_'),'('+left+') '+operation+' ('+right+')',True))
            scenarios.extend([
                ('empty_right','('+left+') EXCEPT ALL ('+empty+')',False),
                ('empty_left','('+empty+') INTERSECT ALL ('+left+')',False),
                ('except_all_nullable_right',
                 '(SELECT id%3 AS k,active AS b FROM business.items) EXCEPT ALL '
                 '(SELECT CASE WHEN id%5=0 THEN NULL::integer ELSE id%3 END AS k,active AS b '
                 'FROM business.items WHERE id<17)',True),
                ('same_input','('+left+') INTERSECT ALL ('+left+')',True),
                ('float_all','('+floating+' UNION ALL '+floating+') EXCEPT ALL ('+floating+' WHERE id<11)',True),
                ('nested','(('+left+') EXCEPT ALL ('+right+')) INTERSECT ALL ('+base+')',True),
                ('window_consumer','SELECT k,s,b,COUNT(*) OVER (PARTITION BY b) AS n FROM (('+left+') EXCEPT ALL ('+right+')) q',True),
            ])
            # Repeated active values (including NULL) create peers within each label.
            scenarios.append(('wide_window_distinct_peers',
                'SELECT DISTINCT label,SUM(amount) OVER (PARTITION BY label ORDER BY active) AS n FROM business.items',True))
            input_scenarios=[
                ('join_input_except_all','('+joined+') EXCEPT ALL ('+joined+' AND r.id<5)',True),
                ('grouped_inputs_intersect_all',
                 '('+grouped+' GROUP BY label,active) INTERSECT ALL '
                 '('+grouped+' WHERE id<>22 GROUP BY label,active)',True),
            ]
            ntile_input = (
                '(SELECT id,0 AS branch FROM business.items '
                'UNION ALL SELECT id,1 AS branch FROM business.items) q'
            )
            scenarios.append(('runtime_ntile_union',
                'SELECT branch,id,NTILE(CASE WHEN id%7=0 THEN NULL::integer '
                'ELSE 2+branch+id%2 END) OVER (ORDER BY branch,id) AS n FROM '+ntile_input,False))
            scenarios.append(('runtime_ntile_original',
                'SELECT branch,user_id,amount,ntile(CAST(COALESCE(abs(user_id),1) AS INTEGER)) '
                'OVER (ORDER BY branch,user_id NULLS LAST,amount NULLS LAST) AS n FROM '
                '(SELECT user_id,amount,0 AS branch FROM business.native_values UNION ALL '
                'SELECT user_id,amount,1 AS branch FROM business.native_values) s',False))
            records=[];executions=set();executed_workers=set()
            for name,sql,distributed in input_scenarios+scenarios:
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')').replace(
                    'business.native_values','read_parquet('+literal(native_files['native_values'])+')')
                ntile_columns={'runtime_ntile_union':(2,), 'runtime_ntile_original':(3,)}
                record=native_oracle(sql,reference=oracle,ordered=False,integer_slots=ntile_columns.get(name,()))
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off']
                described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
                exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                if distributed:
                    hash_exchanges={row[1] for row in exchanges if row[row.index('kind')+1]=='0'}
                    assert hash_exchanges,(name,described)
                    stages=explain_task_counts(described)
                    if name=='join_input_except_all':
                        result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
                        result_plan=next(stage for stage in explain_stage_sections(described) if stage.startswith(f'{result_stage} '))
                        assert stages[result_stage]==3 and any(
                            row['exchange'] in hash_exchanges for row in input_summaries(result_plan)
                        ),(name,described)
                    else:
                        assert not any(row[row.index('kind')+1]=='2' for row in exchanges),(name,described)
                        assert any(count==3 for count in stages.values()),(name,described)
                output=execute_native(root/(name+'-execution'),options)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                actual='SELECT * FROM read_parquet('+literal(result)+')'
                difference='(('+actual+') EXCEPT ALL ('+oracle+')) UNION ALL (('+oracle+') EXCEPT ALL ('+actual+'))'
                assert db.execute(difference).fetchall()==[],(name,result)
                if distributed:
                    handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                    executions.add((handle,observed_result_stage(options,output)))
                record.update(name=name,distributed=distributed);records.append(record)
                print('PASS distributed-set-ops '+name,flush=True)
            native_baseline(
                'SELECT NTILE(CASE WHEN id=0 THEN 0 ELSE 2 END) OVER (ORDER BY branch,id) FROM '+ntile_input,
                ordered=False,integer_slots=(0,))
            original_ntile = next(sql for name,sql,_ in scenarios if name=='runtime_ntile_original')
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) '+original_ntile+' LIMIT 1')
            assert any('finite consumption would gather input rows for runtime NTILE' in error['M']
                       for error in errors),errors
            assert query(original_ntile+' LIMIT 0')==[]
            one_source_ntile=original_ntile.replace(
                'SELECT user_id,amount,1 AS branch FROM business.native_values',
                'SELECT 42::BIGINT,0::BIGINT,1')
            one_source_result=query(one_source_ntile+' LIMIT 1')
            one_source_oracle=one_source_ntile.replace(
                'business.native_values','read_parquet('+literal(native_files['native_values'])+')')
            expected_rows=[[None if value is None else str(value) for value in row]
                           for row in db.execute(one_source_oracle).fetchall()]
            assert len(one_source_result)==1 and one_source_result[0] in expected_rows,one_source_result
            blocking_ntile='SELECT max(n) AS n FROM ('+original_ntile+') s LIMIT 1'
            native_oracle(blocking_ntile,reference=blocking_ntile.replace(
                'business.native_values','read_parquet('+literal(native_files['native_values'])+')'),integer_slots=(0,))
            skippable_ntile=('SELECT id AS n FROM business.items WHERE id=0 UNION ALL '
                             'SELECT max(n) FROM ('+original_ntile+') s LIMIT 1')
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) '+skippable_ntile)
            assert any('finite consumption would gather input rows for runtime NTILE' in error['M']
                       for error in errors),errors
            saved=root/'except_all.bound';oracle=scenarios[6][1].replace('business.items','read_parquet('+literal(typed)+')')
            for reuse in ['on','off']:
                options=['--native-query',saved,'--partitions','3','--aqe','on','--reuse-hash-partitioning',reuse,
                         '--native-optimizer-rule','unused-columns=off','--native-optimizer-rule','filter-pushdown=off']
                output=execute_native(root/('switches-'+reuse),options)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                actual='SELECT * FROM read_parquet('+literal(result)+')'
                assert db.execute('(('+actual+') EXCEPT ALL ('+oracle+')) UNION ALL (('+oracle+') EXCEPT ALL ('+actual+'))').fetchall()==[],reuse
            deadline=time.monotonic()+5
            while len(executed_workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in executions:
                            executed_workers.add(event['worker_id'])
                assert len(executed_workers)==2 or time.monotonic()<deadline,(executed_workers,sorted(executions))
                if len(executed_workers)<2:time.sleep(.05)
            (root/'distributed-set-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'executed_workers':sorted(executed_workers),'reuse_switches':['on','off']},indent=2)+'\n')
            print('PASS distributed-set-ops complete tuple bags, NULL/NaN/zero, typed values, consumers and switches',flush=True)
            return
        if args.case=='distributed-global-windows':
            scenarios=[
                ('full_count','SELECT id,COUNT(*) OVER () AS n FROM business.items'),
                ('full_aggregates','SELECT id,SUM(amount) OVER () AS total,AVG(amount::double precision) OVER () AS average,MIN(amount) OVER () AS lo,MAX(amount) OVER () AS hi FROM business.items'),
                ('filtered','SELECT id,COUNT(amount) FILTER(WHERE active) OVER () AS n,SUM(amount) FILTER(WHERE active) OVER () AS total FROM business.items'),
                ('full_ordered_frame','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total FROM business.items'),
                ('rank_peers','SELECT id,RANK() OVER (ORDER BY amount%30 DESC NULLS FIRST) AS r,DENSE_RANK() OVER (ORDER BY amount%30 DESC NULLS FIRST) AS d FROM business.items'),
                ('fractional','SELECT id,PERCENT_RANK() OVER (ORDER BY label NULLS FIRST) AS p,CUME_DIST() OVER (ORDER BY label NULLS FIRST) AS c FROM business.items'),
                ('row_number','SELECT id,ROW_NUMBER() OVER (ORDER BY amount DESC NULLS LAST,id) AS n FROM business.items'),
                ('ntile','SELECT id,NTILE(3) OVER (ORDER BY id) AS n,NTILE(1000) OVER (ORDER BY id) AS many FROM business.items'),
                ('ntile_constant_empty','SELECT id,NTILE(3) OVER (ORDER BY id) AS n FROM business.items WHERE id<0'),
                ('ntile_dynamic','SELECT id,NTILE(CASE WHEN id%2=0 THEN 2 ELSE 3 END) OVER (ORDER BY id) AS n FROM business.items'),
                ('ntile_null','SELECT id,NTILE(NULL::integer) OVER (ORDER BY id) AS n FROM business.items'),
                ('mixed_aggregate_rank','SELECT id,SUM(amount) OVER () AS total,RANK() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items'),
                ('unordered','SELECT id,RANK() OVER () AS r,DENSE_RANK() OVER () AS d,PERCENT_RANK() OVER () AS p,CUME_DIST() OVER () AS c FROM business.items'),
                ('all_peers','SELECT id,RANK() OVER (ORDER BY active) AS r,DENSE_RANK() OVER (ORDER BY active) AS d,CUME_DIST() OVER (ORDER BY active) AS c FROM business.items'),
                ('consumer','SELECT id,n FROM (SELECT id,ROW_NUMBER() OVER (ORDER BY amount DESC NULLS LAST,id) AS n FROM business.items) q WHERE n<8'),
                ('aggregate_empty','SELECT id,COUNT(*) OVER () AS n FROM business.items WHERE id<0'),
                ('rank_empty','SELECT id,RANK() OVER (ORDER BY id) AS n FROM business.items WHERE id<0'),
                ('aggregate_singleton','SELECT id,SUM(amount) OVER () AS n FROM business.items WHERE id=1'),
                ('fraction_singleton','SELECT id,PERCENT_RANK() OVER (ORDER BY id) AS p,CUME_DIST() OVER (ORDER BY id) AS c FROM business.items WHERE id=1'),
                ('sliding','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items'),
                ('bounded_both','SELECT id,MIN(amount) OVER (ORDER BY amount DESC NULLS FIRST,id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS n FROM business.items'),
                ('bounded_empty','SELECT id,COUNT(*) OVER (ORDER BY id ROWS BETWEEN 4 FOLLOWING AND 2 FOLLOWING) AS n FROM business.items'),
                ('bounded_exclude','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
                ('navigation','SELECT id,LAG(amount,4,-1) OVER (ORDER BY id) AS p,LEAD(amount,-2,-1) OVER (ORDER BY id) AS n FROM business.items'),
                ('navigation_dynamic','SELECT id,LAG(amount,CASE WHEN active THEN 1 ELSE 3 END,-1) OVER (ORDER BY id) AS p,LEAD(amount,CASE WHEN active THEN NULL::integer ELSE -2 END,-1) OVER (ORDER BY id) AS n FROM business.items'),
                ('navigation_null','SELECT id,LAG(amount,NULL::integer,-1) OVER (ORDER BY id) AS p,LEAD(amount,0,-1) OVER (ORDER BY id) AS n FROM business.items'),
                ('bounded_groups','SELECT id,COUNT(*) OVER (ORDER BY amount%30 DESC NULLS FIRST GROUPS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS n FROM business.items'),
                ('bounded_groups_ties','SELECT id,SUM(amount) OVER (ORDER BY amount%30 GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
                ('bounded_range_peers','SELECT id,COUNT(*) OVER (ORDER BY amount%30 RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM business.items'),
                ('cumulative_rows','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s,COUNT(amount) FILTER(WHERE active) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM business.items'),
                ('cumulative_suffix','SELECT id,MIN(amount) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s,MAX(amount) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS m FROM business.items'),
                ('cumulative_range','SELECT id,SUM(amount) OVER (ORDER BY amount%30 DESC NULLS FIRST) AS s,COUNT(*) OVER (ORDER BY amount%30 DESC NULLS FIRST) AS n FROM business.items'),
                ('cumulative_groups','SELECT id,AVG(amount::double precision) OVER (ORDER BY amount%30 GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s FROM business.items'),
                ('bounded_values','SELECT id,FIRST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS f,LAST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS l,NTH_VALUE(amount,2) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS n FROM business.items'),
                ('cumulative_offset_rows','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS s,COUNT(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS n FROM business.items'),
                ('cumulative_offset_suffix','SELECT id,MIN(amount) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS s,COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS n FROM business.items'),
                ('cumulative_offset_groups','SELECT id,SUM(amount) OVER (ORDER BY amount%30 GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS s FROM business.items'),
                ('cumulative_offset_empty','SELECT id,COUNT(*) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 99999 PRECEDING) AS n FROM business.items'),
                ('value_prefix','SELECT id,FIRST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS f,LAST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS l,NTH_VALUE(amount,2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS n FROM business.items'),
                ('value_suffix_exclude','SELECT id,FIRST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS f,NTH_VALUE(amount,CASE WHEN active THEN 1 ELSE 3 END) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
                ('value_group_exclude','SELECT id,FIRST_VALUE(active) OVER (ORDER BY active GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS f,LAST_VALUE(active) OVER (ORDER BY active GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS l FROM business.items'),
                ('ntile_mixed_rank','SELECT id,NTILE(CASE WHEN active THEN 2 ELSE 3 END) OVER (ORDER BY id) AS n,ROW_NUMBER() OVER (ORDER BY id) AS r FROM business.items'),
                ('ntile_empty','SELECT id,NTILE(0) OVER (ORDER BY id) AS n FROM business.items WHERE id<0'),
                ('halo_range_both','SELECT id,SUM(amount) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS s,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS n FROM business.items'),
                ('halo_range_desc','SELECT id,COUNT(*) OVER (ORDER BY amount DESC NULLS FIRST RANGE BETWEEN 15 PRECEDING AND 10 FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
                ('halo_range_null_peers','SELECT id,COUNT(*) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
                ('halo_range_values','SELECT id,FIRST_VALUE(active) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS f,NTH_VALUE(active,2) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items'),
                ('halo_range_calendar','SELECT id,COUNT(*) OVER (ORDER BY day RANGE BETWEEN INTERVAL \'1 day\' PRECEDING AND INTERVAL \'2 days\' FOLLOWING) AS n FROM business.items'),
                ('halo_range_empty_frame','SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 4 FOLLOWING AND 2 FOLLOWING) AS n FROM business.items'),
                ('tail_range_prefix','SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS n,NTH_VALUE(id,2) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS v FROM business.items'),
                ('tail_range_suffix','SELECT id,SUM(amount) OVER (ORDER BY id DESC RANGE BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS n,FIRST_VALUE(id) OVER (ORDER BY id DESC RANGE BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS v FROM business.items'),
                ('tail_range_calendar',"SELECT id,COUNT(*) OVER (ORDER BY day RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 day' PRECEDING) AS n,LAST_VALUE(day) OVER (ORDER BY day RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 day' PRECEDING) AS v FROM business.items"),
                ('tail_range_null','SELECT id,COUNT(*) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS FIRST RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM business.items'),
                ('mixed_frame_families','SELECT id,RANK() OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS r,COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS n,LAG(id,2) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS p FROM business.items'),
                ('mixed_prefix_families','SELECT id,COUNT(*) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n,FIRST_VALUE(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v,ROW_NUMBER() OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS r FROM business.items'),
                ('state_exclude_prefix','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS s,COUNT(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM business.items'),
                ('state_exclude_suffix','SELECT id,SUM(amount) FILTER (WHERE active) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS s FROM business.items'),
                ('state_exclude_group','SELECT id,COUNT(*) OVER (ORDER BY active GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS n FROM business.items'),
                ('state_exclude_ties','SELECT id,SUM(amount) OVER (ORDER BY id%3 GROUPS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
                ('state_exclude_range','SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
                ('state_exclude_whole','SELECT id,SUM(amount) OVER (ORDER BY id%3 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
                ('state_ordered_whole','SELECT id,SUM(amount::double precision) OVER (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS s,AVG(amount::double precision) OVER (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS a FROM business.items'),
                ('text_state_whole','SELECT id,MIN(label) OVER () AS lo,MAX(label) OVER () AS hi FROM business.items'),
            ]
            records=[]
            for name,sql in scenarios:
                print('RUN distributed-global-windows '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                record=native_oracle(sql,ordered=False,integer_slots=(1,2) if name=="ntile" else (1,) if name.startswith("ntile_") else ())
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off']
                described=explain_native(options)
                output=execute_native(root/(name+'-distributed'),options)
                if name in ('ntile','ntile_constant_empty'):
                    assert ('range_boundaries pending execution-time sampling' in described and
                            'Exchange RangePartitioning' in described),(name,described)
                    (root/(name+'-sampled-explain.txt')).write_text(described)
                    described=observed_native_plan(options,output)
                    assert_global_ntile_phases(described, buckets=1 if name=='ntile_constant_empty' else 3)
                else:
                    assert_complete_global_window(described)
                (root/(name+'-plan.txt')).write_text(described)
                if name.startswith(('state_','cumulative_')):
                    assert_complete_global_window(described, require_gather=True)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                observed=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                assert sorted(observed,key=repr)==sorted(expected,key=repr),(name,observed,expected)
                record.update(name=name,explain=explanation,distributed_plan=described);records.append(record)
                (root/'distributed-global-windows.json').write_text(json.dumps({'scenarios':records},indent=2)+'\n')
                print('PASS distributed-global-windows '+name,flush=True)
            outcome_checks=[]
            for sql in [
                'SELECT id,NTILE(CASE WHEN active THEN 0 ELSE 2 END) OVER (ORDER BY id) FROM business.items',
                'SELECT id,NTILE(-1) OVER (ORDER BY id) FROM business.items',
                'SELECT id,NTILE(0) OVER (ORDER BY id) FROM business.items LIMIT 0',
                'SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN -1 PRECEDING AND 1 FOLLOWING) FROM business.items',
                'SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND -1 FOLLOWING) FROM business.items',
                'SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN -1 PRECEDING AND 1 FOLLOWING) FROM business.items LIMIT 0',
            ]:
                outcome_checks.append(native_baseline(sql,ordered=False,integer_slots=(1,) if 'NTILE(' in sql else ()))
                (root/'distributed-global-windows.json').write_text(
                    json.dumps({'scenarios':records,'outcome_checks':outcome_checks},indent=2)+'\n')
            print('PASS distributed-global-windows native PG, two Workers, aggregate/rank consumers',flush=True)
            return
        if args.case=='partitioned-window':
            scenarios=[
                ('integer_rank','SELECT id,ROW_NUMBER() OVER (PARTITION BY id%4 ORDER BY amount DESC NULLS LAST,id) AS n FROM business.items',True),
                ('nullable_composite','SELECT id,RANK() OVER (PARTITION BY label,active ORDER BY amount%30 NULLS FIRST) AS n,COUNT(*) OVER (PARTITION BY label,active) AS c FROM business.items',True),
                ('rank_filter_keeps_peers',
                 'SELECT id,n FROM (SELECT id,RANK() OVER (PARTITION BY active ORDER BY label NULLS FIRST) AS n '
                 'FROM business.items) q WHERE n<=1',True),
                ('wide_sum','SELECT id,SUM(amount) OVER (PARTITION BY label ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS n FROM business.items',True),
                ('wide_sum_filtered',"SELECT id,SUM(amount) FILTER(WHERE active) OVER (PARTITION BY label ORDER BY id RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS n FROM business.items",True),
                ('rows_frame','SELECT id,SUM(amount::double precision) OVER (PARTITION BY active ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS n FROM business.items',True),
                ('range_peers','SELECT id,COUNT(*) OVER (PARTITION BY label ORDER BY amount%30 RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM business.items',True),
                ('range_desc_nullable_peers',
                 'SELECT id,COUNT(*) OVER (PARTITION BY active '
                 'ORDER BY CASE WHEN id%5=0 THEN NULL::bigint ELSE amount%30 END DESC NULLS FIRST '
                 'RANGE BETWEEN 15 PRECEDING AND 5 FOLLOWING EXCLUDE CURRENT ROW) AS n '
                 'FROM business.items',True),
                ('groups_frame','SELECT id,COUNT(*) OVER (PARTITION BY active ORDER BY amount%30 GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n FROM business.items',True),
                ('groups_extreme_offset','SELECT id,COUNT(*) OVER (PARTITION BY active ORDER BY amount%30 GROUPS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING EXCLUDE TIES) AS n FROM business.items',True),
                ('float_partition',"SELECT id,COUNT(*) OVER (PARTITION BY CASE WHEN id%3=0 THEN '-0'::double precision WHEN id%3=1 THEN '0'::double precision ELSE 'NaN'::double precision END) AS n FROM business.items",True),
                ('different_windows','SELECT id,ROW_NUMBER() OVER (PARTITION BY label ORDER BY id) AS n,ROW_NUMBER() OVER (PARTITION BY id%3 ORDER BY id DESC) AS m FROM business.items',True),
                ('join_consumer','SELECT a.id,b.id AS other,ROW_NUMBER() OVER (PARTITION BY a.label ORDER BY a.id,b.id) AS n FROM business.items a JOIN business.items b ON a.active=b.active',True),
                ('global_window','SELECT id,COUNT(*) OVER () AS n FROM business.items',False),
                ('empty','SELECT id,COUNT(*) OVER (PARTITION BY label) AS n FROM business.items WHERE id<0',False),
                ('empty_ordered','SELECT id,ROW_NUMBER() OVER (PARTITION BY label,active ORDER BY id) AS n FROM business.items WHERE id<0 ORDER BY id',False),
            ]
            records=[];window_workers=set();window_executions=set()
            for name,sql,distributed in scenarios:
                record=native_oracle(sql,ordered=False)
                expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options=['--native-query',saved,'--partitions','3','--aqe','off']
                described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
                exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                if distributed:
                    assert any(row[row.index('kind')+1]=='0' for row in exchanges),(name,described)
                    assert not any(row[row.index('kind')+1]=='2' for row in exchanges),(name,described)
                    stages=list(explain_task_counts(described).values())
                    assert any(count==3 for count in stages),(name,described)
                elif name=='empty_ordered':
                    assert 'range_boundaries pending execution-time sampling' in described,described
                    assert all(operator in described for operator in ('Sort','Exchange','Window')),described
                    assert not exchanges,described
                elif name=='global_window':
                    assert not any(row[row.index('kind')+1]=='0' for row in exchanges),(name,described)
                    assert any(row[row.index('kind')+1]=='2' for row in exchanges),(name,described)
                output=execute_native(root/(name+'-execution'),options)
                (root/(name+'-submission.txt')).write_text(output)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                observed=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                assert sorted(observed,key=repr)==sorted(expected,key=repr),(name,observed,expected)
                if distributed:
                    handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                    window_executions.add((handle,observed_result_stage(options,output)))
                record.update(name=name,distributed=distributed);records.append(record)
                print('PASS partitioned-window '+name,flush=True)
            # Required preparation remains active when independent optimizations are disabled.
            sql=scenarios[0][1];saved=root/'integer_rank.bound'
            expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
            for reuse in ['on','off']:
                options=['--native-query',saved,'--partitions','3','--aqe','off','--reuse-hash-partitioning',reuse,
                         '--native-optimizer-rule','unused-columns=off','--native-optimizer-rule','filter-pushdown=off']
                output=execute_native(root/('switches-'+reuse),options)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                assert sorted(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall(),key=repr)==sorted(expected,key=repr),reuse
            output=execute_native(root/'adaptive-window',['--native-query',saved,'--partitions','3','--aqe','on'])
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            assert sorted(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall(),key=repr)==sorted(expected,key=repr)
            deadline=time.monotonic()+5
            while len(window_workers)<2:
                for log in root.glob('worker-policy-*.log'):
                    for line in log.read_text().splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue # A concurrent logger may still be writing the final line.
                        if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in window_executions:
                            window_workers.add(event['worker_id'])
                assert len(window_workers)==2 or time.monotonic()<deadline,(window_workers,sorted(window_executions))
                if len(window_workers)<2:time.sleep(.05)
            (root/'partitioned-window-acceptance.json').write_text(json.dumps({'scenarios':records,'workers':2,'partitions':3,'reuse_switches':['on','off'],'aqe':['off','on'],'executed_window_workers':sorted(window_workers)},indent=2)+'\n')
            print('PASS partitioned-window complete groups, native order/frames, NULL/NaN/zero, empty/global and switches',flush=True)
            return
        if args.case=='physical-expression-keys':
            scenarios=[
                ('computed_group','SELECT user_id%4 AS bucket,SUM(amount::double precision) AS total FROM business.orders GROUP BY user_id%4 ORDER BY bucket', ['bucket','total']),
                ('hidden_order_slice','SELECT user_id FROM business.orders ORDER BY amount::double precision+user_id DESC NULLS LAST,user_id LIMIT 9 OFFSET 2', ['user_id']),
                ('computed_distinct_on','SELECT DISTINCT ON (user_id%4) user_id,amount FROM business.orders ORDER BY user_id%4,amount::double precision*-1 ASC NULLS LAST,user_id', ['user_id','amount']),
                ('computed_window_keys','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY user_id%3 ORDER BY amount::double precision+user_id NULLS LAST,user_id) AS ranked FROM business.orders ORDER BY user_id', ['user_id','ranked']),
                ('shared_computed_window_spec','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY user_id%3 ORDER BY amount::double precision+user_id NULLS LAST,user_id) AS row_no,RANK() OVER (PARTITION BY user_id%3 ORDER BY amount::double precision+user_id NULLS LAST,user_id) AS rank_no FROM business.orders ORDER BY user_id', ['user_id','row_no','rank_no']),
                ('computed_range_frame','SELECT user_id,SUM(amount::double precision) OVER (ORDER BY amount::double precision+user_id RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS total FROM business.orders WHERE user_id<8 ORDER BY user_id', ['user_id','total']),
                ('equivalent_partition_lists','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY user_id%3 ORDER BY amount,user_id) AS row_no,RANK() OVER (PARTITION BY user_id%3,user_id%3 ORDER BY amount,user_id) AS rank_no FROM business.orders ORDER BY user_id', ['user_id','row_no','rank_no']),
                ('heterogeneous_computed_windows','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY user_id%3 ORDER BY amount::double precision+user_id NULLS LAST,user_id) AS forward_rank,ROW_NUMBER() OVER (PARTITION BY user_id%2 ORDER BY amount::double precision-user_id DESC NULLS FIRST,user_id) AS reverse_rank FROM business.orders ORDER BY user_id', ['user_id','forward_rank','reverse_rank']),
                ('nullable_repeated_keys','SELECT user_id FROM business.orders ORDER BY CASE WHEN user_id%3=0 THEN NULL ELSE user_id%2 END NULLS FIRST,CASE WHEN user_id%3=0 THEN NULL ELSE user_id%2 END NULLS LAST,user_id LIMIT 12 OFFSET 1', ['user_id']),
                ('failable_case_window',"SELECT user_id,ROW_NUMBER() OVER (ORDER BY CASE WHEN user_id=0 THEN 0::bigint ELSE CAST(CASE WHEN user_id=0 THEN 'bad' ELSE '1' END AS bigint) END,user_id) AS ranked FROM business.orders WHERE user_id<8 ORDER BY user_id LIMIT 5", ['user_id','ranked']),
                ('empty_computed_group','SELECT user_id%4 AS bucket,SUM(amount::double precision) AS total FROM business.orders WHERE user_id<0 GROUP BY user_id%4 ORDER BY bucket', ['bucket','total']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-expression-keys '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True)
                assert record['field_names']==names,(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-expression-keys.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-expression-keys '+name,flush=True)
            (root/'physical-expression-keys.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; computed relational keys, hidden output slots, NULL and evaluation boundaries'},indent=2)+'\n')
            print('PASS resident PG physical-expression-keys',root)
            return
        if args.case=='physical-input-reads':
            scenarios=[
                ('sliced_probe','SELECT q.user_id,r.amount AS right_amount FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 7 OFFSET 2) q JOIN business.orders r ON q.user_id=r.user_id ORDER BY q.user_id,r.amount', ['user_id','right_amount']),
                ('grouped_probe','SELECT q.user_id,q.largest,r.amount AS right_amount FROM (SELECT user_id,MAX(amount) AS largest FROM business.orders GROUP BY user_id) q JOIN business.orders r ON q.user_id=r.user_id ORDER BY q.user_id,r.amount', ['user_id','largest','right_amount']),
                ('union_probe','SELECT q.user_id,r.amount AS right_amount FROM (SELECT user_id FROM business.orders WHERE user_id<3 UNION ALL SELECT user_id FROM business.orders WHERE user_id<5) q JOIN business.orders r ON q.user_id=r.user_id ORDER BY q.user_id,r.amount', ['user_id','right_amount']),
                ('chained_broadcasts','SELECT l.user_id,r.amount AS middle_amount,s.amount AS last_amount FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id JOIN business.orders s ON l.user_id=s.user_id WHERE l.user_id<6 ORDER BY l.user_id,r.amount,s.amount', ['user_id','middle_amount','last_amount']),
                ('empty_probe','SELECT l.user_id,r.amount AS right_amount FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<0 ORDER BY l.user_id,r.amount', ['user_id','right_amount']),
                ('empty_build','SELECT l.user_id,r.amount AS right_amount FROM business.orders l JOIN (SELECT user_id,amount FROM business.orders WHERE user_id<0) r ON l.user_id=r.user_id WHERE l.user_id<6 ORDER BY l.user_id,r.amount', ['user_id','right_amount']),
                ('duplicate_build','SELECT l.user_id,r.amount AS right_amount FROM business.orders l JOIN (SELECT user_id,amount FROM business.orders WHERE user_id<3 UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<3) r ON l.user_id=r.user_id WHERE l.user_id<6 ORDER BY l.user_id,r.amount', ['user_id','right_amount']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-input-reads '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True)
                assert record['field_names']==names,(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-input-reads.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-input-reads '+name,flush=True)
            # Known fixed-build/optimized orientation limitation, not a read adapter failure.
            known_rejections=[]
            for rejected_sql in [
                'SELECT l.user_id,r.amount AS right_amount FROM business.orders l LEFT JOIN (SELECT user_id,amount FROM business.orders WHERE user_id<0) r ON l.user_id=r.user_id WHERE l.user_id<6 ORDER BY l.user_id,r.amount',
                'SELECT l.user_id,r.amount AS right_amount FROM business.orders l LEFT JOIN (SELECT user_id,amount FROM business.orders WHERE user_id<3 UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<3) r ON l.user_id=r.user_id WHERE l.user_id<6 ORDER BY l.user_id,r.amount',
            ]:
                db.execute(rejected_sql.replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
                rejected_rows,errors,_,_=client.query(rejected_sql)
                assert not rejected_rows and errors and errors[0]['C']=='0A000' and 'broadcast side cannot preserve unmatched rows' in errors[0]['M'],errors
                known_rejections.append({'sql':rejected_sql,'classification':'unrestored fixed BroadcastRight/optimized outer-join orientation','sqlstate':'0A000','message':errors[0]['M']})
            (root/'physical-input-reads.json').write_text(json.dumps({'status':'passed','scenarios':records,'known_rejections':known_rejections,'scope':'resident PG, production master, two registered Workers; explicit BroadcastRight with derived probe/build domains'},indent=2)+'\n')
            print('PASS resident PG physical-input-reads',root)
            return
        if args.case=='physical-order-demand':
            scenarios=[
                ('derived_hidden_slice','SELECT chosen FROM (SELECT user_id AS chosen FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 9 OFFSET 2) q ORDER BY chosen',True,['chosen']),
                ('filter_after_slice','SELECT chosen FROM (SELECT user_id AS chosen FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 12 OFFSET 2) q WHERE chosen%2=0 ORDER BY chosen',True,['chosen']),
                ('nested_slices','SELECT user_id FROM (SELECT user_id FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 15 OFFSET 3) first_slice ORDER BY user_id DESC LIMIT 8 OFFSET 1) second_slice ORDER BY user_id LIMIT 4 OFFSET 1',True,['user_id']),
                ('computed_projection_slice','SELECT shifted FROM (SELECT user_id+1000::bigint AS shifted FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 20 OFFSET 2) chosen LIMIT 5 OFFSET 3) q ORDER BY shifted',True,['shifted']),
                ('filter_between_sort_slice','SELECT user_id FROM (SELECT user_id FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id) ordered_rows WHERE user_id%3=0 LIMIT 4 OFFSET 1) q ORDER BY user_id',True,['user_id']),
                ('join_order_stop','SELECT q.user_id,r.amount AS right_amount FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 6 OFFSET 1) q JOIN business.orders r ON q.user_id=r.user_id ORDER BY q.user_id',True,['user_id','right_amount']),
                ('aggregate_order_stop','SELECT SUM(q.user_id::double precision) AS total FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 6 OFFSET 1) q',False,['total']),
                ('union_order_stop','SELECT user_id FROM (SELECT user_id FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 4) high_rows UNION ALL SELECT user_id FROM (SELECT user_id FROM business.orders ORDER BY amount ASC NULLS LAST,user_id LIMIT 4) low_rows) combined ORDER BY user_id',True,['user_id']),
                ('window_order_stop','SELECT user_id,ROW_NUMBER() OVER (ORDER BY user_id ASC) AS ranked FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 7 OFFSET 1) chosen ORDER BY user_id',True,['user_id','ranked']),
                ('distinct_order_stop','SELECT DISTINCT user_id%3 AS bucket FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 10 OFFSET 1) chosen ORDER BY bucket',True,['bucket']),
                ('materialized_cte_join','WITH shared AS MATERIALIZED (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 7 OFFSET 1) SELECT l.user_id,r.user_id AS again FROM shared l JOIN shared r ON l.user_id=r.user_id ORDER BY l.user_id',True,['user_id','again']),
                ('materialized_cte_repeated','WITH shared AS MATERIALIZED (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 7 OFFSET 1) SELECT user_id FROM (SELECT user_id FROM shared UNION ALL SELECT user_id FROM shared) combined ORDER BY user_id',True,['user_id']),
                ('post_slice_failable_projection',"SELECT CAST(CASE WHEN user_id=0 THEN 'bad' ELSE '1' END AS bigint) AS safe_value FROM (SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 5) chosen ORDER BY safe_value",True,['safe_value']),
                ('empty_hidden_slice','SELECT chosen FROM (SELECT user_id AS chosen FROM business.orders WHERE user_id<0 ORDER BY amount DESC NULLS LAST,user_id LIMIT 5) q ORDER BY chosen',True,['chosen']),
                ('zero_hidden_slice','SELECT chosen FROM (SELECT user_id AS chosen FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 0) q ORDER BY chosen',True,['chosen']),
            ]
            records=[]
            for name,sql,ordered,names in scenarios:
                print('RUN physical-order-demand '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=ordered)
                assert record['field_names']==names,(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-order-demand.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-order-demand '+name,flush=True)
            (root/'physical-order-demand.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; internal column demand and order across row-preserving chains and explicit stop boundaries'},indent=2)+'\n')
            print('PASS resident PG physical-order-demand',root)
            return
        if args.case=='physical-result-contract':
            scenarios=[
                ('count_star','SELECT COUNT(*) AS n FROM business.orders',True,['n']),
                ('count_nullable','SELECT COUNT(amount) AS present FROM business.orders',True,['present']),
                ('empty_count','SELECT COUNT(*) AS n FROM business.orders WHERE false',True,['n']),
                ('grouped_count','SELECT user_id,COUNT(*) AS n FROM business.orders GROUP BY user_id ORDER BY user_id',True,['user_id','n']),
                ('count_after_join','SELECT COUNT(*) AS matches FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id',True,['matches']),
                ('union_counts','SELECT COUNT(*) AS n FROM business.orders WHERE user_id<2 UNION ALL SELECT COUNT(*) AS n FROM business.orders WHERE user_id<3',False,['n']),
                ('constant_result','SELECT 1::bigint AS fixed FROM business.orders WHERE user_id<3',False,['fixed']),
            ]
            records=[]
            for name,sql,ordered,names in scenarios:
                print('RUN physical-result-contract '+name,flush=True)
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=ordered)
                assert record['field_names']==names,(name,record['field_names'])
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                record.update(name=name,explain=explanation);records.append(record)
                print('PASS physical-result-contract '+name,flush=True)
            (root/'physical-result-contract.json').write_text(json.dumps({'status':'passed','scenarios':records},indent=2)+'\n')
            print('PASS resident PG physical-result-contract',root)
            return
        if args.case=='physical-multi-window':
            scenarios=[
                ('different_partitions','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS per_amount,ROW_NUMBER() OVER (ORDER BY user_id) AS overall FROM business.orders ORDER BY user_id', ['user_id','per_amount','overall']),
                ('different_orders','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id ASC) AS forwards,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id DESC) AS backwards FROM business.orders ORDER BY user_id', ['user_id','forwards','backwards']),
                ('different_offsets','SELECT user_id,SUM(amount::double precision) OVER (ORDER BY user_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS one_back,SUM(amount::double precision) OVER (ORDER BY user_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS two_back FROM business.orders ORDER BY user_id', ['user_id','one_back','two_back']),
                ('different_frame_modes','SELECT user_id,SUM(amount::double precision) OVER (ORDER BY amount ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rows_total,SUM(amount::double precision) OVER (ORDER BY amount RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_total FROM business.orders WHERE user_id<8 ORDER BY user_id', ['user_id','rows_total','range_total']),
                ('different_exclusion','SELECT user_id,SUM(amount::double precision) OVER (ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS included,SUM(amount::double precision) OVER (ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS excluded FROM business.orders WHERE user_id<8 ORDER BY user_id', ['user_id','included','excluded']),
                ('interleaved_outputs','SELECT user_id,ROW_NUMBER() OVER (ORDER BY user_id) AS first_rank,ROW_NUMBER() OVER (ORDER BY user_id DESC) AS reverse_rank,RANK() OVER (ORDER BY user_id) AS third_rank FROM business.orders ORDER BY user_id', ['user_id','first_rank','reverse_rank','third_rank']),
                ('filtered_windows','SELECT user_id,per_amount,overall FROM (SELECT user_id,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS per_amount,ROW_NUMBER() OVER (ORDER BY user_id DESC) AS overall FROM business.orders) q WHERE per_amount=1 OR overall<3 ORDER BY user_id LIMIT 8', ['user_id','per_amount','overall']),
                ('grouped_windows','SELECT user_id,MAX(amount) AS largest,ROW_NUMBER() OVER (ORDER BY MAX(amount) DESC NULLS LAST,user_id) AS highest,ROW_NUMBER() OVER (ORDER BY MAX(amount) ASC NULLS FIRST,user_id) AS lowest FROM business.orders GROUP BY user_id ORDER BY user_id LIMIT 8', ['user_id','largest','highest','lowest']),
                ('window_join_consumer','SELECT q.user_id,q.per_amount,q.overall,r.amount FROM (SELECT user_id,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS per_amount,ROW_NUMBER() OVER (ORDER BY user_id DESC) AS overall FROM business.orders) q JOIN business.orders r ON q.user_id=r.user_id WHERE q.overall<4 ORDER BY q.user_id', ['user_id','per_amount','overall','amount']),
                ('empty_windows','SELECT user_id,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS per_amount,ROW_NUMBER() OVER (ORDER BY user_id) AS overall FROM business.orders WHERE user_id<0 ORDER BY user_id', ['user_id','per_amount','overall']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-multi-window '+name,flush=True)
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True)
                assert record['field_names']==names,(name,record['field_names'])
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                print('PASS physical-multi-window '+name,flush=True)
            (root/'physical-multi-window.json').write_text(json.dumps({'status':'passed','scenarios':records},indent=2)+'\n')
            print('PASS resident PG physical-multi-window',root)
            return
        if args.case=='physical-hidden-order':
            scenarios=[
                ('hidden_sort','SELECT user_id FROM business.orders ORDER BY amount DESC NULLS FIRST,user_id', ['user_id']),
                ('hidden_topn','SELECT user_id FROM business.orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 5 OFFSET 2', ['user_id']),
                ('hidden_expression','SELECT user_id AS chosen FROM business.orders ORDER BY amount%11 DESC NULLS FIRST,user_id LIMIT 7', ['chosen']),
                ('mixed_keys','SELECT amount FROM business.orders ORDER BY amount ASC NULLS LAST,user_id DESC LIMIT 8', ['amount']),
                ('visible_prefix_hidden_suffix','SELECT amount%3 AS bucket,user_id FROM business.orders ORDER BY bucket ASC NULLS LAST,amount DESC NULLS FIRST,user_id LIMIT 20', ['bucket','user_id']),
                ('hidden_join','SELECT l.user_id AS chosen FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id ORDER BY r.amount DESC NULLS LAST,l.user_id LIMIT 5', ['chosen']),
                ('hidden_aggregate','SELECT user_id FROM business.orders GROUP BY user_id ORDER BY MAX(amount) DESC NULLS LAST,user_id LIMIT 5', ['user_id']),
                ('hidden_window_input',
                 'SELECT position,user_id AS chosen FROM '
                 '(SELECT amount,user_id,ROW_NUMBER() OVER (PARTITION BY amount%3 ORDER BY user_id DESC) AS position '
                 'FROM business.orders WHERE user_id<12) q '
                 'ORDER BY amount DESC NULLS LAST,chosen LIMIT 5 OFFSET 2',
                 ['position','chosen']),
                ('empty_hidden_sort','SELECT user_id FROM business.orders WHERE user_id<0 ORDER BY amount,user_id', ['user_id']),
                ('zero_hidden_topn','SELECT user_id FROM business.orders ORDER BY amount,user_id LIMIT 0', ['user_id']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-hidden-order '+name,flush=True)
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=True)
                assert record['field_names']==names,(name,record['field_names'])
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                distributed=explanation['Distributed Plan']
                assert 'strategy "Spark SQLExecutionRDD' in distributed or (
                    'range_boundaries pending execution-time sampling' in distributed and
                    'Exchange RangePartitioning' in distributed),explanation
                record.update(name=name,explain=explanation);records.append(record)
                print('PASS physical-hidden-order '+name,flush=True)
            (root/'physical-hidden-order.json').write_text(json.dumps({'status':'passed','scenarios':records},indent=2)+'\n')
            print('PASS resident PG physical-hidden-order',root)
            return
        if args.case=='physical-runtime-boundaries':
            client.socket.settimeout(30)
            incarnation=next(token.split('=',1)[1] for token in (root/'worker.log').read_text().split() if token.startswith('incarnation='))
            def capacity():return list(map(int,rpc(worker_endpoint,7,json.dumps(incarnation)).split()))
            def diagnostics():return rpc(endpoint,6,'LEMO_CLUSTER 1 diagnostics')
            def drained():
                deadline=time.monotonic()+10
                while True:
                    status=diagnostics();slots,running,queued=capacity()
                    if 'LEMO_QUERIES 1 0' in status and running==0 and queued==0:return
                    assert time.monotonic()<deadline,(status,slots,running,queued)
                    time.sleep(.02)
            def published():
                return set((root/'master').glob('session-*/**/result-remote.txt')) | set((root/'master').glob('session-*/**/result.parquet'))
            records=[]
            slow='SELECT SUM(s.value::double precision) AS total FROM generate_series(1::bigint,1000000000::bigint) AS s(value)'
            query('EXPLAIN '+slow) # Validate the owned plan before waiting for execution.
            baseline=published()
            client.socket.sendall(packet(b'Q',slow.encode()+b'\0'))
            deadline=time.monotonic()+10
            while capacity()[1]==0:
                assert time.monotonic()<deadline,diagnostics()
                time.sleep(.01)
            # The Worker has accepted an active task, rather than only a queued PG request.
            client.cancel()
            rows,errors,_,_=client.read_until(b'Z')
            assert not rows and errors and errors[0]['C']=='57014',(rows,errors)
            drained();assert published()==baseline,published()
            assert query('SELECT user_id,amount FROM business.orders ORDER BY user_id LIMIT 3')==[['0',None],['1','1'],['2','2']]
            drained();records.append({'name':'active_worker_cancel','sqlstate':'57014','drained':True})
            print('PASS physical-runtime-boundaries active_worker_cancel',flush=True)
            query("BEGIN READ ONLY; SAVEPOINT interrupted; SET LOCAL statement_timeout='150ms'")
            baseline=published()
            rows,errors,_,_=client.query(slow)
            assert not rows and errors and errors[0]['C']=='57014',(rows,errors)
            drained();assert published()==baseline,published()
            query('ROLLBACK TO SAVEPOINT interrupted; COMMIT')
            assert query('SELECT user_id,amount FROM business.orders ORDER BY user_id LIMIT 3')==[['0',None],['1','1'],['2','2']]
            drained();records.append({'name':'statement_timeout_savepoint','sqlstate':'57014','drained':True})
            print('PASS physical-runtime-boundaries statement_timeout_savepoint',flush=True)
            for name,sql,message in [
                ('worker_overflow','SELECT l.user_id,l.amount+9223372036854775807::bigint AS broken FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id','overflow'),
                ('worker_scalar_cardinality','SELECT (SELECT amount FROM business.orders WHERE user_id<2) AS scalar_value','more than one row'),
                ('worker_scalar_duplicate_nulls',
                 'SELECT (SELECT amount FROM business.orders WHERE user_id IN (0,7)) AS scalar_value',
                 'more than one row'),
            ]:
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                baseline=published()
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and errors[0]['C']=='XX000' and message in errors[0]['M'].casefold(),(name,rows,errors)
                drained();assert published()==baseline,published()
                assert query('SELECT user_id,amount FROM business.orders ORDER BY user_id LIMIT 3')==[['0',None],['1','1'],['2','2']]
                drained();records.append({'name':name,'error':errors[0],'drained':True})
                print('PASS physical-runtime-boundaries '+name,flush=True)
            (root/'physical-runtime-boundaries.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, one registered Worker; cancellation, timeout, execution errors, no final publication and connection reuse'},indent=2)+'\n')
            print('PASS resident PG physical-runtime-boundaries',root)
            return
        if args.case=='physical-combinations':
            scenarios=[
                ('join_group_having_slice','SELECT l.user_id,SUM(r.amount::double precision) AS total FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<8 GROUP BY l.user_id HAVING SUM(r.amount::double precision)>0 ORDER BY total DESC,l.user_id LIMIT 3 OFFSET 1',True),
                ('join_filtered_group_count',
                 'SELECT l.active,COUNT(*) AS row_count FROM business.items l '
                 'JOIN business.items r ON l.id=r.id WHERE r.amount>30 GROUP BY l.active',False),
                ('left_join_on_group_count',
                 'SELECT l.active,COUNT(*) AS row_count,COUNT(r.id) AS matched_count FROM business.items l '
                 'LEFT JOIN business.items r ON l.id=r.id AND r.amount>30 GROUP BY l.active',False),
                ('left_join_where_group_count',
                 'SELECT l.active,COUNT(*) AS row_count,COUNT(r.id) AS matched_count FROM business.items l '
                 'LEFT JOIN business.items r ON l.id=r.id WHERE r.amount>30 GROUP BY l.active',False),
                ('left_join_unmatched_group_count',
                 'SELECT l.active,COUNT(*) AS row_count,COUNT(r.id) AS matched_count FROM business.items l '
                 'LEFT JOIN business.items r ON l.id=r.id AND r.amount>30 WHERE r.id IS NULL GROUP BY l.active',False),
                ('three_way_join','SELECT l.user_id,l.amount AS a,r.amount AS b,t.amount AS c FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id JOIN business.orders t ON r.user_id=t.user_id WHERE l.user_id<4 ORDER BY l.user_id,a,b,c LIMIT 7',True),
                ('nested_aggregate','SELECT q.user_id,MAX(q.total) AS peak FROM (SELECT user_id,SUM(amount::double precision) AS total FROM business.orders GROUP BY user_id) q GROUP BY q.user_id HAVING MAX(q.total)>0 ORDER BY peak DESC,q.user_id LIMIT 4',True),
                ('shared_aggregate_consumers','WITH shared AS MATERIALIZED (SELECT user_id,SUM(amount::double precision) AS total FROM business.orders WHERE user_id<8 GROUP BY user_id) SELECT l.user_id,l.total AS a,r.total AS b FROM shared l JOIN shared r ON l.user_id=r.user_id WHERE l.total>0 ORDER BY a DESC,l.user_id LIMIT 4',True),
                ('exists_group_having','SELECT l.user_id,SUM(l.amount::double precision) AS total FROM business.orders l WHERE EXISTS (SELECT 1 FROM business.orders r WHERE r.user_id=l.user_id AND r.amount>0) GROUP BY l.user_id HAVING SUM(l.amount::double precision)>0 ORDER BY total DESC,l.user_id LIMIT 4',True),
                ('union_group_having','SELECT q.user_id,SUM(q.amount::double precision) AS total FROM (SELECT user_id,amount FROM business.orders WHERE user_id<5 UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<3) q GROUP BY q.user_id HAVING SUM(q.amount::double precision)>0 ORDER BY total DESC,q.user_id LIMIT 4',True),
                ('window_filter_slice','SELECT q.user_id,q.amount,q.position FROM (SELECT user_id,amount,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS position FROM business.orders) q WHERE q.position=1 ORDER BY q.amount NULLS FIRST,q.user_id LIMIT 5',True),
                ('grouping_having_slice','SELECT user_id,GROUPING(user_id)::bigint AS mask,COUNT(*)::bigint AS n FROM business.orders GROUP BY GROUPING SETS ((user_id),()) HAVING COUNT(*)>0 ORDER BY mask DESC,user_id NULLS FIRST LIMIT 5',True),
                ('conditional_fallible_projection',
                 'SELECT a.id,CASE WHEN a.label IS NULL THEN CAST(a.label AS INTEGER) ELSE b.id END AS guarded_case,'
                 'COALESCE(CASE WHEN a.label IS NOT NULL THEN b.id END,CAST(a.label AS INTEGER)) AS guarded_coalesce '
                 'FROM business.items a JOIN business.items b ON a.id=b.id',False),
                ('empty_join_aggregate',
                 'SELECT COUNT(*) AS row_count, COUNT(r.amount) AS amount_count, SUM(r.amount::double precision) AS total '
                 'FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id '
                 'WHERE l.user_id<0 HAVING COUNT(*)=0',False),
            ]
            records=[]
            for name,sql,ordered in scenarios:
                print('RUN physical-combinations '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=ordered)
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                distributed=explanation['Distributed Plan']
                assert 'strategy "Spark SQLExecutionRDD' in distributed or (
                    'range_boundaries pending execution-time sampling' in distributed and
                    'Exchange RangePartitioning' in distributed),explanation
                record.update(name=name,explain=explanation)
                records.append(record)
                (root/'physical-combinations.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-combinations '+name,flush=True)
            (root/'physical-combinations.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; composed physical operators'},indent=2)+'\n')
            print('PASS resident PG physical-combinations',root)
            return
        if args.case=='physical-operators-first-batch':
            scenarios=[
                ('values','SELECT v.k,v.v FROM (VALUES (1::bigint,10::bigint),(1::bigint,10::bigint),(NULL::bigint,20::bigint)) AS v(k,v)',False),
                ('generator','SELECT s.value FROM generate_series(1::bigint,5::bigint) AS s(value)',False),
                ('empty_generator','SELECT s.value FROM generate_series(5::bigint,1::bigint) AS s(value)',False),
                ('cross_join','SELECT l.user_id AS left_id,r.user_id AS right_id FROM business.orders l CROSS JOIN business.orders r WHERE l.user_id<3 AND r.user_id<2',False),
                ('non_equi_join','SELECT l.user_id AS left_id,r.user_id AS right_id FROM business.orders l JOIN business.orders r ON l.user_id<r.user_id WHERE l.user_id<3 AND r.user_id<4',False),
                ('distinct','SELECT DISTINCT amount FROM business.orders',False),
                ('ordered_distinct','SELECT DISTINCT ON (amount) user_id,amount FROM business.orders ORDER BY amount NULLS FIRST,user_id',True),
                ('union_all','SELECT amount FROM business.orders WHERE user_id<8 UNION ALL SELECT amount FROM business.orders WHERE user_id<4',False),
                ('union_distinct','SELECT amount FROM business.orders WHERE user_id<8 UNION SELECT amount FROM business.orders WHERE user_id<4',False),
                ('intersect_all','SELECT amount FROM business.orders WHERE user_id<8 INTERSECT ALL SELECT amount FROM business.orders WHERE user_id<4',False),
                ('intersect_distinct','SELECT amount FROM business.orders WHERE user_id<8 INTERSECT SELECT amount FROM business.orders WHERE user_id<4',False),
                ('except_all','SELECT amount FROM business.orders WHERE user_id<8 EXCEPT ALL SELECT amount FROM business.orders WHERE user_id<4',False),
                ('except_distinct','SELECT amount FROM business.orders WHERE user_id<8 EXCEPT SELECT amount FROM business.orders WHERE user_id<4',False),
                ('window','SELECT user_id,amount,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS position FROM business.orders',False),
                ('shared_cte','WITH shared AS MATERIALIZED (SELECT user_id,amount FROM business.orders WHERE user_id<8) SELECT l.user_id,l.amount AS left_amount,r.amount AS right_amount FROM shared l JOIN shared r ON l.user_id=r.user_id',False),
                ('shared_cte_bag','WITH shared AS MATERIALIZED (SELECT amount FROM business.orders WHERE user_id<8) SELECT amount FROM shared UNION ALL SELECT amount FROM shared',False),
                ('grouping_sets','SELECT user_id,SUM(amount::double precision) AS total FROM business.orders GROUP BY GROUPING SETS ((user_id),())',False),
                ('grouping_masks_count','SELECT user_id,GROUPING(user_id),COUNT(amount) AS n FROM business.orders GROUP BY GROUPING SETS ((user_id),())',False),
                ('duplicate_grouping_sets','SELECT user_id,GROUPING(user_id)::bigint AS mask,COUNT(*)::bigint AS n FROM business.orders GROUP BY GROUPING SETS ((user_id),(user_id),())',False),
                ('scalar_subquery','SELECT (SELECT amount FROM business.orders WHERE user_id=1) AS scalar_value',False),
                ('correlated_exists','SELECT l.user_id,l.amount FROM business.orders l WHERE l.user_id<8 AND EXISTS (SELECT 1 FROM business.orders r WHERE r.user_id=l.user_id AND r.amount IS NOT NULL)',False),
                ('not_in_null','SELECT user_id,amount FROM business.orders WHERE user_id<8 AND amount NOT IN (SELECT amount FROM business.orders WHERE user_id<4)',False),
            ]
            expected_names={
                'values':['k','v'],'generator':['value'],'empty_generator':['value'],
                'cross_join':['left_id','right_id'],'non_equi_join':['left_id','right_id'],
                'distinct':['amount'],'ordered_distinct':['user_id','amount'],
                'union_all':['amount'],'union_distinct':['amount'],'intersect_all':['amount'],
                'intersect_distinct':['amount'],'except_all':['amount'],'except_distinct':['amount'],
                'window':['user_id','amount','position'],'shared_cte':['user_id','left_amount','right_amount'],
                'shared_cte_bag':['amount'],'grouping_sets':['user_id','total'],
                'grouping_masks_count':['user_id','grouping','n'],'duplicate_grouping_sets':['user_id','mask','n'],
                'scalar_subquery':['scalar_value'],'correlated_exists':['user_id','amount'],'not_in_null':['user_id','amount'],
            }
            records=[]
            for name,sql,ordered in scenarios:
                print('RUN physical-operators-first-batch '+name,flush=True)
                reference=sql.replace('business.orders','read_parquet('+literal(file)+')')
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=reference,ordered=ordered)
                assert record['field_names']==expected_names[name],(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation)
                records.append(record)
                print('PASS physical-operators-first-batch '+name,flush=True)
            cardinality_sql='SELECT (SELECT amount FROM business.orders WHERE user_id<2) AS scalar_value'
            print('RUN physical-operators-first-batch scalar_cardinality_error',flush=True)
            cardinality_record=native_oracle(cardinality_sql,
                reference=cardinality_sql.replace('business.orders','read_parquet('+literal(file)+')'),
                error=('XX000','more than one row'))
            cardinality_record.update(name='scalar_cardinality_error')
            records.append(cardinality_record)
            print('PASS physical-operators-first-batch scalar_cardinality_error',flush=True)
            (root/'physical-operators-first-batch.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; direct physical operator families'},indent=2)+'\n')
            print('PASS resident PG physical-operators-first-batch',root)
            return
        if args.case=='physical-pipeline':
            scenarios=[
                ('read','SELECT user_id,amount FROM business.orders',False),
                ('filter','SELECT user_id,amount FROM business.orders WHERE amount>995',False),
                ('project','SELECT amount AS value FROM business.orders WHERE amount>995',False),
                ('inner_join','SELECT l.user_id,l.amount AS left_amount,r.amount AS right_amount FROM business.orders l INNER JOIN business.orders r ON l.user_id=r.user_id',False),
                ('grouped_aggregate','SELECT user_id,SUM(amount::double precision) AS total FROM business.orders GROUP BY user_id',False),
                ('global_aggregate','SELECT SUM(amount::double precision) AS total FROM business.orders',False),
                ('empty_read','SELECT user_id,amount FROM business.orders WHERE false',False),
                ('empty_global_aggregate','SELECT SUM(amount::double precision) AS total FROM business.orders WHERE false',False),
                ('sort','SELECT user_id,amount FROM business.orders ORDER BY amount DESC NULLS FIRST,user_id',True),
                ('ordered_limit','SELECT user_id,amount FROM business.orders ORDER BY amount DESC NULLS FIRST,user_id LIMIT 3 OFFSET 1',True),
                ('zero_limit','SELECT user_id,amount FROM business.orders LIMIT 0',False),
            ]
            records=[]
            for name,sql,ordered in scenarios:
                print('RUN physical-pipeline '+name,flush=True)
                reference=sql.replace('business.orders','read_parquet('+literal(file)+')')
                record=native_oracle(sql,reference=reference,ordered=ordered)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation)
                records.append(record)
                print('PASS physical-pipeline '+name,flush=True)
            (root/'physical-pipeline.json').write_text(json.dumps({'status':'passed','scenarios':records,'scope':'resident PG, production master, two registered Workers; first-slice physical plan'},indent=2)+'\n')
            print('PASS resident PG physical-pipeline',root)
            return
        if args.case=='native-default':
            assert query("SELECT proname FROM pg_catalog.pg_proc WHERE pronamespace='pg_catalog'::regnamespace AND proname IN ('lemo_scalar_value','lemo_slice_bounds','lemo_deferred_error','lemo_sort_demand')")==[]
            assert query('SELECT 1')==[['1']]
            query('SET plan_cache_mode=force_generic_plan')
            query('PREPARE native_default_cached(bigint) AS SELECT count(*) FROM business.orders WHERE user_id>$1')
            assert query('EXECUTE native_default_cached(997)')==[['2']]
            before=json.loads(query('EXPLAIN (FORMAT JSON) EXECUTE native_default_cached(997)')[0][0])[0]
            assert before['Planning Path']=='native' and before['Fallback'].startswith('disabled'),before
            assert 'Spark SQLExecutionRDD' in json.dumps(before['Distributed Plan']), before
            assert query('EXECUTE native_default_cached(998)')==[['1']]
            after=json.loads(query('EXPLAIN (FORMAT JSON) EXECUTE native_default_cached(997)')[0][0])[0]
            assert after['Planning Path']=='native' and after['Distributed Plan']==before['Distributed Plan'],after
            assert query('SELECT count(*) FROM business.orders')==[['1000']]
            assert query('SELECT 1')==[['1']]
            query('DEALLOCATE native_default_cached')
            query('PREPARE native_default_grouped(bigint) AS '
                  'SELECT amount,COUNT(*) AS n FROM business.orders WHERE user_id>$1 GROUP BY amount')
            partition_checks=[]
            for partitions in (3, 5, 3):
                query(f'SET lemo.query_partitions={partitions}')
                statement='EXECUTE native_default_grouped(997)'
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+statement)[0][0])[0]
                assert explanation['Planning Path']=='native',explanation
                distributed=explanation['Distributed Plan']
                counts=explain_task_counts(distributed)
                sources=source_stages(distributed)
                non_source_counts={stage:count for stage,count in counts.items() if stage not in sources}
                assert partitions in non_source_counts.values(),(partitions,distributed)
                partition_checks.append({'requested_partitions':partitions,'non_source_task_counts':non_source_counts})
                assert Counter(map(tuple,query(statement)))==Counter({('998','1'):1,('999','1'):1})
            query('DEALLOCATE native_default_grouped; RESET lemo.query_partitions; SET plan_cache_mode=force_custom_plan')
            query('PREPARE native_default_custom(bigint) AS SELECT count(*) FROM business.orders WHERE user_id>$1')
            assert query('EXECUTE native_default_custom(997)')==[['2']]
            assert query('EXECUTE native_default_custom(998)')==[['1']]
            query('DEALLOCATE native_default_custom; SET plan_cache_mode=auto')
            assert query('SELECT count(*) FROM business.orders')==[['1000']]
            (root/'native-default.json').write_text(json.dumps({
                'planning_path':'native','cached_generic_native_preserved':True,'custom_replanning_preserved':True,
                'system_sql_preserved':True,'cached_generic_partition_checks':partition_checks,
            },indent=2)+'\n')
            print('PASS native planning/fresh preparation/cached native Portal',root)
            return
        if args.case=='native-set-scope':
            set_cte = ("WITH q AS (SELECT user_id AS n FROM business.orders WHERE user_id=1 "
                       "UNION ALL SELECT 2::bigint) SELECT n FROM q")
            bound_plan, errors, _, _ = client.query('SELECT pg_catalog.lemo_compile(' + literal(set_cte) + ')')
            assert bound_plan and not errors, errors
            (root/'ordinary-set-cte.plan').write_text(bound_plan[0][0])
            print('PASS ordinary set CTE Binder/export', flush=True)
            prefix='WITH x AS MATERIALIZED (SELECT user_id AS k FROM business.orders WHERE user_id<$1) '
            bodies=[
                prefix+'SELECT u.k,u.v FROM (SELECT a.k,(SELECT AVG(b.k) FROM x b WHERE b.k<=a.k) AS v FROM x a UNION ALL SELECT a.k,CAST(NULL AS double precision) FROM x a) u ORDER BY 1,2 NULLS LAST',
                prefix+'SELECT count(*) FROM (SELECT a.k,EXISTS(SELECT 1 FROM x b WHERE b.k=a.k) AS v FROM x a INTERSECT SELECT a.k,EXISTS(SELECT 1 FROM x b WHERE b.k<=a.k) FROM x a) u',
                prefix+'SELECT DISTINCT u.k FROM (SELECT a.k,(SELECT max(b.k) FROM x b WHERE b.k=a.k) AS v FROM x a UNION SELECT a.k,(SELECT max(b.k) FROM x b WHERE b.k<a.k) FROM x a) u ORDER BY 1',
                'WITH x AS MATERIALIZED (SELECT user_id AS k,CAST(user_id AS double precision) AS v FROM business.orders WHERE user_id<$1 UNION ALL SELECT a.user_id,(SELECT AVG(b.user_id) FROM business.orders b WHERE b.user_id<=a.user_id) FROM business.orders a WHERE a.user_id<$1) SELECT count(*) FROM x a JOIN x b ON a.k=b.k',
            ]
            evidence=[]
            for mode in ['force_generic_plan','force_custom_plan']:
                query('SET plan_cache_mode='+mode)
                for index,body in enumerate(bodies):
                    name='native_set_scope_'+str(index)
                    query('PREPARE '+name+'(bigint) AS '+body)
                    statement=name.encode();client.socket.sendall(packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                    _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,body,errors)
                    at=2;oids=[]
                    for _ in range(struct.unpack_from('!H',description)[0]):
                        at=description.index(b'\0',at)+1;oids.append(struct.unpack_from('!I',description,at+6)[0]);at+=18
                    assert oids==([20,701] if index==0 else [20]),(index,oids)

                    for value in [4,0,None,2]:
                        argument='NULL' if value is None else str(value)
                        rows,errors,executed_desc,_=client.query('EXECUTE '+name+'('+argument+')')
                        assert not errors and executed_desc==description,(mode,index,value,errors,executed_desc,description)
                        oracle=body.replace('business.orders','read_parquet('+literal(file)+')')
                        expected=db.execute(oracle,[value]).fetchall()
                        def normalized(items):return Counter(tuple(None if v is None else 't' if v is True else 'f' if v is False else Decimal(str(v)) for v in row) for row in items)
                        assert normalized(rows)==normalized(expected),(mode,body,value,rows,expected)
                        evidence.append({'mode':mode,'query':index,'value':value,'rows':len(rows)})
                    query('DEALLOCATE '+name)
            query('SET plan_cache_mode=auto')
            (root/'native-set-scope.json').write_text(json.dumps({'queries':evidence,'materialized_cte':True,'full_lexical_root':True},indent=2)+'\n')
            print('PASS native set probe lexical CTE/SubLinks/generic/custom scopes',root)
            return
        if args.case=='native-analyzer':
            evidence=[]
            for sql,expected,oid in [
                ('SELECT id/2 AS value FROM business.items WHERE id=3',[['1.5']],701),
                ('SELECT id+1 AS value FROM business.items WHERE id=3',[['4']],23),
                ('SELECT AVG(amount) AS value FROM business.orders',[[str(db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]],701),
                ('SELECT AVG(amount) AS value FROM business.orders WHERE user_id<0',[[None]],701),
                ('SELECT SUM(amount) AS value FROM business.orders',[[str(db.execute('SELECT SUM(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]],1700),
            ]:
                rows,errors,description,_=client.query(sql);assert not errors and rows==expected,(sql,rows,errors,expected)
                at=description.index(b'\0',2)+1;assert struct.unpack_from('!I',description,at+6)[0]==oid,(sql,description)
                evidence.append({'sql':sql,'rows':rows,'oid':oid})
            for mode in ['force_generic_plan','force_custom_plan']:
                query('SET plan_cache_mode='+mode)
                for projection in ['$1::numeric','COALESCE($1::numeric,0)']:
                    rows,errors,_,_=client.query('PREPARE denied_numeric(numeric) AS SELECT '+projection+' FROM business.orders WHERE user_id=1')
                    assert not rows and errors and errors[0]['C']=='0A000',(mode,projection,rows,errors)
                query('PREPARE fixed_numeric(numeric) AS SELECT CAST($1 AS numeric(18,2)) FROM business.orders WHERE user_id=1')
                assert query('EXECUTE fixed_numeric(1.25)')==[['1.25']]
                assert query('EXECUTE fixed_numeric(NULL)')==[[None]]
                query('DEALLOCATE fixed_numeric')
            query('SET plan_cache_mode=auto')
            saved=root/'native-sql-explain.bound'
            saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal('SELECT id/2 AS quotient FROM business.items WHERE id=3')+')')[0][0])
            description=explain_native(['--native-query',saved,'--shared-table','items='+str(typed)])
            assert 'native_fragment' in description and 'planning_path legacy' not in description,description
            (root/'native-master-sql-explain.log').write_text(description)
            (root/'native-analyzer.json').write_text(json.dumps({'queries':evidence,'unbounded_numeric_output_rejected':True,'fixed_numeric_parameter_supported':True},indent=2)+'\n')
            print('PASS unified native Analyzer arithmetic/aggregate/public parameter provenance',root)
            return
        if args.case=='native-lifecycle':
            query('SET lemo.query_result_batch_rows=4')
            rows,errors,average_desc,_=client.query('SELECT AVG(amount) AS mean FROM business.orders')
            assert not errors and math.isclose(float(rows[0][0]),db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0],rel_tol=1e-12),(rows,errors)
            at=average_desc.index(b'\0',2)+1;assert struct.unpack_from('!I',average_desc,at+6)[0]==701,average_desc
            assert query('SELECT AVG(amount) FROM business.orders WHERE user_id<0')==[[None]]

            def diagnostics():return rpc(endpoint,6,'LEMO_CLUSTER 1 diagnostics')
            def empty_registry(timeout=6):
                deadline=time.monotonic()+timeout
                while 'LEMO_QUERIES 1 0' not in diagnostics():
                    assert time.monotonic()<deadline,diagnostics();time.sleep(.02)
            def engine_stats():return {k:int(v) for k,v in (item.split('=') for item in query('SELECT pg_catalog.lemo_execution_stats()')[0][0].split())}
            query('BEGIN');failed('SELECT COUNT(*) FROM business.orders','25006');query('ROLLBACK')
            query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');failed('SELECT COUNT(*) FROM business.orders','0A000');query('ROLLBACK')
            from test_pg_parameters import check_parameters
            parameters=check_parameters(client,query,failed,engine_stats,empty_registry,native=True)
            query('BEGIN READ ONLY; DECLARE native_cursor NO SCROLL CURSOR FOR SELECT id FROM business.items')
            assert len(query('FETCH FORWARD 2 FROM native_cursor'))==2
            assert len(query('FETCH FORWARD ALL FROM native_cursor'))==21
            query('SAVEPOINT negative_fetch');failed('FETCH FORWARD -1 FROM native_cursor','0A000');query('ROLLBACK TO SAVEPOINT negative_fetch; CLOSE native_cursor; COMMIT')
            # Independent clients use the same native planning path.
            options=''
            environment=dict(os.environ,PGOPTIONS=options)
            result=subprocess.run(list(map(str,[install/'bin/psql','-XAt','-h',sockets,'-p','55439','-d','postgres','-c','SELECT COUNT(*) FROM business.orders'])),env=environment,capture_output=True,text=True,timeout=30)
            assert result.returncode==0 and result.stdout.strip()=='1000',(result.stdout,result.stderr)
            libraries=list((install/'lib').glob('libpq.dylib'))+list((install/'lib').glob('libpq.so'))
            pq=ctypes.CDLL(str(libraries[0]));pq.PQconnectdb.argtypes=[ctypes.c_char_p];pq.PQconnectdb.restype=ctypes.c_void_p
            pq.PQstatus.argtypes=[ctypes.c_void_p];pq.PQstatus.restype=ctypes.c_int
            pq.PQexec.argtypes=[ctypes.c_void_p,ctypes.c_char_p];pq.PQexec.restype=ctypes.c_void_p
            pq.PQresultStatus.argtypes=[ctypes.c_void_p];pq.PQresultStatus.restype=ctypes.c_int
            pq.PQgetvalue.argtypes=[ctypes.c_void_p,ctypes.c_int,ctypes.c_int];pq.PQgetvalue.restype=ctypes.c_char_p
            pq.PQclear.argtypes=[ctypes.c_void_p];pq.PQfinish.argtypes=[ctypes.c_void_p]
            connection=pq.PQconnectdb(('host='+str(sockets)+" port=55439 dbname=postgres user="+getpass.getuser()+" options='"+options+"'").encode())
            assert pq.PQstatus(connection)==0
            try:
                result=pq.PQexec(connection,b'SELECT COUNT(*) FROM business.orders')
                try:assert pq.PQresultStatus(result)==2 and pq.PQgetvalue(result,0,0)==b'1000'
                finally:pq.PQclear(result)
            finally:pq.PQfinish(connection)
            empty_registry()
            # Real native cancellation and timeout while an owned test Worker is
            # stopped. No production fault-injection switches are installed.
            query('PREPARE cancel_bound AS SELECT COUNT(*) FROM business.orders WHERE user_id >= $1')
            os.kill(worker_process.pid,signal.SIGSTOP)
            try:
                client.socket.sendall(packet(b'Q',b'EXECUTE cancel_bound(0)\0'))
                deadline=time.monotonic()+3
                while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
                client.cancel();time.sleep(.05)
            finally:os.kill(worker_process.pid,signal.SIGCONT)
            _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors
            assert query('SELECT 1')==[['1']];empty_registry()
            query("SET statement_timeout='150ms'; BEGIN READ ONLY; SAVEPOINT cancellation")
            os.kill(worker_process.pid,signal.SIGSTOP)
            try:
                client.socket.sendall(packet(b'Q',b'EXECUTE cancel_bound(0)\0'));time.sleep(.25)
            finally:os.kill(worker_process.pid,signal.SIGCONT)
            _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors
            # Subtransaction abort must close remote state before ROLLBACK TO is sent.
            empty_registry();query('ROLLBACK TO SAVEPOINT cancellation; COMMIT; SET statement_timeout=0')
            try:
                assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
            except BaseException:
                try: snapshot=diagnostics()
                except Exception as error: snapshot='diagnostic capture failed: '+repr(error)
                (root/'native-lifecycle-post-cancel-diagnostics.txt').write_text(snapshot)
                raise
            cancel_path=engine_stats();assert cancel_path['executor_entries']==0 and cancel_path['custom_scan_plans']==0,cancel_path
            (root/'parameter-cancel-path.json').write_text(json.dumps(cancel_path,indent=2)+'\n')
            # An actual killed Worker is replaced while the same native PG query waits.
            os.kill(worker_process.pid,signal.SIGSTOP)
            client.socket.sendall(packet(b'Q',b'SELECT COUNT(*) AS n,AVG(amount) AS mean FROM business.orders\0'))
            deadline=time.monotonic()+3
            while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
            worker_process.kill();worker_process.wait(timeout=3)
            start([binary,'worker',endpoint,'127.0.0.1:0',root/'worker-replacement'],'worker');worker_process=children[-1]
            rows,errors,_,_=client.read_until(b'Z');expected_mean=db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0]
            assert not errors and rows[0][0]=='1000' and math.isclose(float(rows[0][1]),expected_mean,rel_tol=1e-12),(rows,errors);empty_registry()
            # Disconnect and SIGKILL cover both proactive cleanup and lease fallback.
            def suspended():
                c=Client(sockets/'.s.PGSQL.55439');clients.append(c)
                assert not c.query('SET lemo.query_result_batch_rows=4')[1]
                parse=b'held\0SELECT id FROM business.items\0'+struct.pack('!H',0);bind=b'held_portal\0held\0'+struct.pack('!HHH',0,0,0)
                c.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'E',b'held_portal\0'+struct.pack('!I',2))+packet(b'H'))
                rows,errors,_,kind=c.read_until(b's');assert len(rows)==2 and not errors and kind==b's';assert 'LEMO_QUERIES 1 1' in diagnostics();return c
            disconnected=suspended();disconnected.close();empty_registry(timeout=2)
            killed=suspended();os.kill(killed.key[0],signal.SIGKILL);killed.socket.close();empty_registry(timeout=6)
            deadline=time.monotonic()+10
            while True:
                try:replacement=Client(sockets/'.s.PGSQL.55439');break
                except (OSError,RuntimeError):assert time.monotonic()<deadline;time.sleep(.05)
            client=replacement;clients.append(client);assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
            held=suspended()
            master_process.kill();master_process.wait(timeout=5)
            held.socket.sendall(packet(b'E',b'held_portal\0'+struct.pack('!I',0))+packet(b'H'))
            _,errors,_,_=held.read_until(b's');assert errors and errors[0]['C']=='08006',errors
            held.socket.sendall(packet(b'S'));held.read_until(b'Z')
            assert query('SELECT 1')==[['1']]
            assert (frontend/'data/postmaster.pid').read_text().splitlines()[0]==postmaster
            path=engine_stats();assert path['executor_entries']==0 and path['custom_scan_plans']==0,path
            (root/'native-lifecycle.json').write_text(json.dumps({'parameters':parameters,'path':path,'master_loss_sqlstate':'08006','all_connections_native':True},indent=2)+'\n')
            print('PASS native resident Portal/parameters/cancel/lease/Worker replacement/master loss',root)
            return
        if args.case=='native-with-ties':
            peers="(VALUES (1,10),(1,11),(1,12),(2,20),(2,21),(NULL::integer,30)) v(k,n)"
            evidence=[]
            def ties_check(sql,wanted):
                rows=query(sql);assert Counter(map(tuple,rows))==Counter(map(tuple,wanted)),(sql,rows,wanted)
                evidence.append({'sql':sql,'rows':rows})
            ties_check('SELECT n FROM '+peers+' ORDER BY k FETCH FIRST 2 ROWS WITH TIES', [['10'],['11'],['12']])
            ties_check('SELECT k FROM '+peers+' ORDER BY k OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES', [['1'],['1']])
            ties_check('SELECT n FROM '+peers+' ORDER BY k DESC NULLS FIRST FETCH FIRST 1 ROW WITH TIES', [['30']])
            ties_check('SELECT n FROM '+peers+' ORDER BY k OFFSET 9223372036854775807 ROWS FETCH FIRST 9223372036854775807 ROWS WITH TIES', [])
            ties_check("SELECT CAST(s AS integer) FROM (VALUES ('bad')) v(s) ORDER BY s FETCH FIRST 0 ROWS WITH TIES", [])
            ties_check("SELECT CAST(s AS integer) FROM (VALUES (1,'7'),(2,'bad')) v(k,s) ORDER BY k FETCH FIRST 1 ROW WITH TIES", [['7']])
            rhs='(VALUES (1,7,1),(1,8,1),(1,9,2),(2,9,1)) b(k,v,s)'
            ties_check('SELECT a.k,8 IN(SELECT b.v FROM '+rhs+' WHERE b.k=a.k ORDER BY b.s FETCH FIRST 1 ROW WITH TIES) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k', [['1','t'],['2','f'],['3','f']])
            ties_check('SELECT a.k,EXISTS(SELECT b.v FROM '+rhs+' WHERE b.k=a.k ORDER BY b.s FETCH FIRST 0 ROWS WITH TIES) FROM (VALUES (1),(2),(3)) a(k)', [['1','f'],['2','f'],['3','f']])
            ties_check('SELECT a.k,(SELECT max(b.v) FROM '+rhs+' WHERE b.k=a.k ORDER BY max(b.v) FETCH FIRST 1 ROW WITH TIES) FROM (VALUES (1),(2),(3)) a(k)', [['1','9'],['2','9'],['3',None]])
            for mode in ['force_generic_plan','force_custom_plan']:
                query('SET plan_cache_mode='+mode)
                query('PREPARE native_ties(bigint,bigint) AS SELECT k FROM '+peers+' ORDER BY k OFFSET $1 ROWS FETCH FIRST $2 ROWS WITH TIES')
                for call_arguments, wanted in (
                    ('0,1', [['1'], ['1'], ['1']]),
                    ('1,1', [['1'], ['1']]),
                    ('2,2', [['1'], ['2'], ['2']]),
                    ('3,1', [['2'], ['2']]),
                    ('5,1', [[None]]),
                    ('6,1', []),
                    ('NULL,1', [['1'], ['1'], ['1']]),
                    ('3,NULL', [['2'], ['2'], [None]]),
                    ('NULL,NULL', [['1'], ['1'], ['1'], ['2'], ['2'], [None]]),
                    ('0,0', []),
                ):
                    ties_check('EXECUTE native_ties('+call_arguments+')',wanted)
                for call_arguments,state in [('-1,-1','2201X'),('0,-1','2201W')]:
                    rows,errors,_,_=client.query('EXECUTE native_ties('+call_arguments+')');assert not rows and errors and errors[0]['C']==state,(mode,call_arguments,rows,errors)
                ties_check('EXECUTE native_ties(3,1)', [['2'], ['2']])
                query('DEALLOCATE native_ties')
            query('SET plan_cache_mode=auto')
            statement=b'native_ties_describe'
            client.socket.sendall(packet(b'P',statement+b'\0SELECT id FROM business.items ORDER BY amount FETCH FIRST $1 ROWS WITH TIES\0'+struct.pack('!H',1)+struct.pack('!I',20))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,description,_=client.read_until(b'Z');assert not errors and description,(errors,description)
            query('CREATE ROLE lemo_reader; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(id) ON business.items TO lemo_reader; SET ROLE lemo_reader')
            rows,errors,_,_=client.query('SELECT id FROM business.items ORDER BY amount FETCH FIRST 0 ROWS WITH TIES');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
            query('RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            (root/'native-with-ties.json').write_text(json.dumps({'queries':evidence,'generic_custom':True,'describe':True,'hidden_order_acl':True},indent=2)+'\n')
            print('PASS native WITH TIES peers/offset/parameters/correlation/Describe/ACL',root)
            return
        if args.case=='native-generators':
            query('SET lemo.query_partitions=5')
            evidence=[]
            def generator_check(sql,reference=None,expected=None):
                rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
                if expected is None:expected=db.execute((reference or sql).replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
                wanted=[[None if value is None else 't' if value is True else 'f' if value is False else str(value) for value in row] for row in expected]
                assert rows==wanted,(sql,rows,wanted)
                evidence.append({'sql':sql,'rows':len(rows)})
                return desc
            for sql_type, oid in (('INTEGER', 23), ('BIGINT', 20)):
                for arguments, expected in (
                    ((1, 3), [(1,), (2,), (3,)]),
                    ((1, 4, 2), [(1,), (3,)]),
                    ((4, 1, -2), [(4,), (2,)]),
                    ((2, 2, 3), [(2,)]),
                    ((2, 2, -3), [(2,)]),
                    ((3, 1, 2), []),
                    ((1, 3, -2), []),
                    ((None, 3), []),
                    ((1, None), []),
                    ((None, 3, 1), []),
                    ((1, None, 1), []),
                    ((1, 3, None), []),
                ):
                    controls = ','.join(f"CAST({'NULL' if value is None else value} AS {sql_type})"
                                        for value in arguments)
                    sql = f'SELECT v FROM generate_series({controls}) WITH ORDINALITY AS s(v,n) ORDER BY n'
                    desc = generator_check(sql, expected=expected)
                    assert struct.unpack_from('!H', desc)[0] == 1, (sql, desc)
                    name_end = desc.index(b'\0', 2)
                    assert struct.unpack_from('!I', desc, name_end + 7)[0] == oid, (sql, desc)
            for controls, value_oid, expected in (
                ("1,3", 23, [(1, 1), (2, 2), (3, 3)]),
                ("3,1,-1", 23, [(3, 1), (2, 2), (1, 3)]),
                ("3,1", 23, []),
                ("NULL::INTEGER,1", 23, []),
                ("1::BIGINT,3::BIGINT", 20, [(1, 1), (2, 2), (3, 3)]),
                ("3::BIGINT,1::BIGINT,-1::BIGINT", 20, [(3, 1), (2, 2), (1, 3)]),
                ("3::BIGINT,1::BIGINT", 20, []),
                ("NULL::BIGINT,1::BIGINT", 20, []),
            ):
                for ordinality, projection, alias in (
                    ("", "v", "s(v)"),
                    (" WITH ORDINALITY", "v,n", "s(v,n)"),
                ):
                    ordering = "n" if ordinality else ("v DESC" if ",-1" in controls else "v")
                    sql = (
                        f"SELECT {projection} FROM ROWS FROM(generate_series({controls}))"
                        f"{ordinality} AS {alias} ORDER BY {ordering}"
                    )
                    columns = ((b"v", value_oid), (b"n", 20)) if ordinality else ((b"v", value_oid),)
                    wanted = expected if ordinality else [(value,) for value, _ in expected]
                    desc = generator_check(sql, expected=wanted)
                    assert struct.unpack_from("!H", desc)[0] == len(columns), (sql, desc)
                    offset = 2
                    for name, oid in columns:
                        end = desc.index(b"\0", offset)
                        assert desc[offset:end] == name, (sql, desc)
                        assert struct.unpack_from("!I", desc, end + 7)[0] == oid, (sql, desc)
                        offset = end + 19
            for controls, value_oid, expected in (
                ('2,2', 23, [(2, 1)]),
                ('2,1', 23, []),
                ('2::BIGINT,1::BIGINT', 20, []),
                ('1,NULL::BIGINT', 20, []),
            ):
                function = f"pg_catalog.generate_series({controls})"
                for source in (function, f"ROWS FROM({function})"):
                    sql = f"SELECT * FROM {source} WITH ORDINALITY"
                    desc = generator_check(sql, expected=expected)
                    assert desc and struct.unpack_from('!H', desc)[0] == 2, (sql, desc)
                    offset = 2
                    for expected_name, oid in ((b'generate_series', value_oid), (b'ordinality', 20)):
                        end = desc.index(b'\0', offset)
                        assert desc[offset:end] == expected_name, (sql, desc)
                        assert struct.unpack_from('!I', desc, end + 7)[0] == oid, (sql, desc)
                        offset = end + 19
            for controls, expected in (
                ('1::INTEGER,3::BIGINT', [(1, 1), (2, 2), (3, 3)]),
                ('3::BIGINT,1::INTEGER,-2::INTEGER', [(3, 1), (1, 2)]),
            ):
                sql = (f'SELECT s.value,s.ordinality FROM generate_series({controls}) '
                       'WITH ORDINALITY AS s(value) ORDER BY s.ordinality')
                desc = generator_check(sql, expected=expected)
                offset = 2
                for expected_name in (b'value', b'ordinality'):
                    end = desc.index(b'\0', offset)
                    assert desc[offset:end] == expected_name, (sql, desc)
                    assert struct.unpack_from('!I', desc, end + 7)[0] == 20, (sql, desc)
                    offset = end + 19
            for sql_type in ('INTEGER', 'BIGINT'):
                controls = f'4::{sql_type},-4::{sql_type},-2::{sql_type}'
                source = f'FROM generate_series({controls}) WITH ORDINALITY AS s(v,n)'
                generator_check(
                    f'SELECT v,n {source} ORDER BY n',
                    expected=[(4, 1), (2, 2), (0, 3), (-2, 4), (-4, 5)],
                )
                generator_check(
                    f'SELECT v,n {source} WHERE v<>0 ORDER BY v',
                    expected=[(-4, 5), (-2, 4), (2, 2), (4, 1)],
                )
            for start, stop in (
                (9223372036854775807, 9223372036854775805),
                (-9223372036854775806, -9223372036854775808),
            ):
                generator_check(
                    f"SELECT v,n FROM generate_series('{start}'::BIGINT,'{stop}'::BIGINT,-2::BIGINT) "
                    "WITH ORDINALITY AS s(v,n) ORDER BY n",
                    expected=[(start, 1), (stop, 2)],
                )
            for kind, bits, oid in (("INTEGER", 32, 23), ("BIGINT", 64, 20)):
                lower, upper = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
                for start, stop, step in (
                    (upper - 1, upper, 1),
                    (upper, upper - 1, -1),
                    (lower, lower + 1, 1),
                    (lower + 1, lower, -1),
                ):
                    sql = (
                        f"SELECT v,n FROM generate_series('{start}'::{kind},'{stop}'::{kind},{step}::{kind}) "
                        "WITH ORDINALITY AS s(v,n) ORDER BY n"
                    )
                    desc = generator_check(sql, expected=[(start, 1), (stop, 2)])
                    assert desc and struct.unpack_from("!H", desc)[0] == 2, (sql, desc)
                    first_end = desc.index(b"\0", 2)
                    assert struct.unpack_from("!I", desc, first_end + 7)[0] == oid, (sql, desc)
                    second_end = desc.index(b"\0", first_end + 19)
                    assert struct.unpack_from("!I", desc, second_end + 7)[0] == 20, (sql, desc)
            failed('SELECT * FROM pg_catalog.unnest(ARRAY[1,NULL,2])', '0A000')
            for arguments in (
                "1.0::NUMERIC,2.0::NUMERIC",
                "1.0::NUMERIC,2.0::NUMERIC,0.5::NUMERIC",
                "TIMESTAMP '2024-01-01',TIMESTAMP '2024-01-02',INTERVAL '1 day'",
                "TIMESTAMPTZ '2024-01-01 00:00:00+00',TIMESTAMPTZ '2024-01-02 00:00:00+00',INTERVAL '1 day'",
                "TIMESTAMPTZ '2024-01-01 00:00:00+00',TIMESTAMPTZ '2024-01-02 00:00:00+00',INTERVAL '1 day','UTC'",
            ):
                sql = f"SELECT * FROM pg_catalog.generate_series({arguments})"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
                assert not rows and description is None and tags == [], (sql, rows, description, tags)
            range_window_sql=(
                'SELECT v,row_number() OVER(ORDER BY v),'
                'count(*) OVER(ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) '
                'FROM generate_series(-3,3) t(v) ORDER BY v')
            query('SET lemo.query_partitions=1')
            generator_check(range_window_sql)
            print('PASS native-generators Range Window with one partition',flush=True)
            query('SET lemo.query_partitions=5')
            for sql in [
                'SELECT * FROM generate_series(1,3)',
                'SELECT * FROM generate_series(3,1,-1)',
                'SELECT * FROM generate_series(3,1)',
                'SELECT * FROM generate_series(5,-5,-2) WITH ORDINALITY t(v,n) ORDER BY n',
                'SELECT v FROM generate_series(-3000,3000) t(v) WHERE v%997=0 ORDER BY v',
                'SELECT count(*),min(v),max(v) FROM generate_series(-3,3) t(v)',
                range_window_sql,
                'SELECT o.user_id,s.v FROM business.orders o CROSS JOIN generate_series(1,3) s(v) WHERE o.user_id<2 ORDER BY 1,2',
                'SELECT v FROM generate_series(1,7,2) t(v) ORDER BY v DESC LIMIT 2 OFFSET 1',
            ]:generator_check(sql)
            generator_check(
                'WITH x AS MATERIALIZED(SELECT v FROM generate_series(1,3) t(v)) '
                'SELECT v FROM x UNION ALL SELECT v FROM x ORDER BY v',
                expected=[(1,), (1,), (2,), (2,), (3,), (3,)])
            print('PASS native-generators shared Gather preserves both UNION ALL branches', flush=True)
            for sql in [
                "SELECT * FROM generate_series('9223372036854775806'::bigint,'9223372036854775807'::bigint)",
                "SELECT * FROM generate_series('-9223372036854775808'::bigint,'-9223372036854775807'::bigint)",
            ]:generator_check(sql)
            for lateral in ("", "LATERAL "):
                generator_check(
                    "SELECT o.user_id,s.v,s.n FROM business.orders o "
                    f"LEFT JOIN {lateral}generate_series(2,1) WITH ORDINALITY AS s(v,n) ON TRUE "
                    "WHERE o.user_id<2 ORDER BY o.user_id",
                    expected=[(0, None, None), (1, None, None)],
                )
            for lateral_source in ('generate_series(1,3) AS s(v)',
                                   '(SELECT generate_series(1,3) AS v) AS s'):
                generator_check(
                    'SELECT o.user_id,s.v FROM business.orders o CROSS JOIN LATERAL '
                    f'{lateral_source} WHERE o.user_id<2 ORDER BY 1,2',
                    expected=[(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (1, 3)],
                )
            for sql in [
                'SELECT * FROM generate_series(NULL::integer,3,0)',
                'SELECT * FROM generate_series(1,NULL::bigint,0)',
                'SELECT * FROM generate_series(1,3,NULL::integer)',
                'SELECT * FROM generate_series(1,3,0) LIMIT 0',
                'SELECT * FROM generate_series(1,3,0) WHERE false',
                'SELECT * FROM generate_series(1::bigint,3::bigint,0::bigint) WITH ORDINALITY LIMIT 0',
            ]:generator_check(sql,expected=[])
            for sql in [
                'SELECT count(*) FROM generate_series(1,3,0)',
                'SELECT * FROM generate_series(1::bigint,3::bigint,0::bigint) WITH ORDINALITY',
            ]:
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(sql,rows,errors)
            print('PASS native-generators FROM zero step errors only on demand',flush=True)
            for sql in [
                'SELECT generate_series(1,3,0) FROM business.orders WHERE user_id<0',
                'SELECT generate_series(1,3,0) FROM business.orders LIMIT 0',
            ]:generator_check(sql,expected=[])
            generator_check(
                'SELECT v FROM generate_series(1,4,2) AS t(v) ORDER BY v',
                expected=[(1,), (3,)])
            generator_check(
                'SELECT v FROM generate_series(4::bigint,1::bigint,-2::bigint) AS t(v) ORDER BY v DESC',
                expected=[(4,), (2,)])
            generator_check(
                'SELECT v,n FROM generate_series(7,7,2) WITH ORDINALITY AS t(v,n)',
                expected=[(7, 1)])
            generator_check(
                'SELECT generate_series(NULL::integer,3) FROM business.orders WHERE user_id=1',
                expected=[])
            generator_check('SELECT generate_series(1,3)',expected=[(1,),(2,),(3,)])
            for kind, oid in (("INTEGER", 23), ("BIGINT", 20)):
                for start, stop, expected in (("2", "2", [["2"]]), ("2", "1", []), ("NULL", "1", [])):
                    sql = f"SELECT generate_series({start}::{kind},{stop}::{kind}) AS v"
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert not errors and rows == expected, (sql, rows, errors)
                    assert tags == [f"SELECT {len(expected)}"], (sql, tags)
                    assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
                    end = description.index(b"\0", 2)
                    assert description[2:end] == b"v", (sql, description)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
            generator_check('SELECT user_id,generate_series(1,user_id) FROM business.orders WHERE user_id=2',
                            expected=[(2,1),(2,2)])
            generator_check('SELECT generate_series(NULL::bigint,3,0)',expected=[])
            rows,errors,_,_=client.query('SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=1')
            assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(rows,errors)
            print('PASS native-generators single integer ProjectSet demand and carried rows',flush=True)
            generator_check('SELECT generate_series(1,3)+1 AS v ORDER BY v',expected=[(2,),(3,),(4,)])
            generator_check('SELECT generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v DESC',
                            expected=[(2,),(2,),(2,),(1,),(1,),(1,)])
            generator_check('SELECT generate_series(1,2) AS v FROM business.orders WHERE user_id<0 ORDER BY v',
                            expected=[])
            print('PASS native-generators ProjectSet global sort preserves expanded rows',flush=True)
            generator_check('SELECT CAST(generate_series(1,3) AS bigint) AS v ORDER BY v',expected=[(1,),(2,),(3,)])
            generator_check('SELECT generate_series(1,3) AS a,generate_series(1,3) AS b ORDER BY a',expected=[(1,1),(2,2),(3,3)])
            generator_check(
                'SELECT o.user_id,s.v,s.n FROM business.orders o '
                'LEFT JOIN LATERAL generate_series(1::bigint,o.user_id) WITH ORDINALITY s(v,n) ON s.n>1 '
                'WHERE o.user_id<4 ORDER BY o.user_id,s.n',
                expected=[(0,None,None),(1,None,None),(2,2,2),(3,2,2),(3,3,3)])
            generator_check(
                'SELECT o.id,s.v,s.n FROM (VALUES (1,2::bigint),(2,2::bigint),(3,NULL::bigint)) o(id,bound) '
                'LEFT JOIN LATERAL generate_series(3::bigint,o.bound,-1::bigint) WITH ORDINALITY s(v,n) '
                'ON s.n=2 ORDER BY o.id,s.n',
                expected=[(1,2,2),(2,2,2),(3,None,None)])
            print("PASS native-generators LEFT LATERAL preserves per-input ordinality",flush=True)
            rows,errors,_,_=client.query('SELECT DISTINCT ON(user_id) user_id,generate_series(1,3) AS v FROM business.orders WHERE user_id<2')
            assert not errors and len(rows)==2 and {row[0] for row in rows}=={'0','1'} and all(row[1] in ('1','2','3') for row in rows),(rows,errors)
            evidence.append({'sql':'DISTINCT ON(user_id) without explicit ORDER BY','rows':len(rows),'comparison':'one expanded row per key; unspecified tie winner'})

            generator_check('SELECT count(*),generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v',expected=[(3,1),(3,2)])
            generator_check('SELECT count(*),generate_series(1,2) AS v FROM business.orders WHERE user_id<0 ORDER BY v DESC',
                            expected=[(0,2),(0,1)])
            print('PASS native-generators single-partition ProjectSet sort after global aggregation',flush=True)
            generator_check('SELECT generate_series(1,2) AS v,count(*) FROM business.orders WHERE user_id<3 GROUP BY v ORDER BY v',expected=[(1,3),(2,3)])
            generator_check('SELECT generate_series(1,2) AS v,row_number() OVER(ORDER BY user_id) FROM business.orders WHERE user_id<2 ORDER BY user_id,v',expected=[(1,1),(2,1),(1,2),(2,2)])
            print('PASS native-generators ProjectSet carries original Window row numbers',flush=True)
            generator_check('SELECT generate_series(1,2) AS v,row_number() OVER(ORDER BY generate_series(1,2)) FROM business.orders WHERE user_id=0 ORDER BY v',expected=[(1,1),(2,2)])
            generator_check('SELECT DISTINCT generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v',expected=[(1,),(2,)])
            generator_check('SELECT DISTINCT ON(user_id) user_id,generate_series(1,2) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id',expected=[(0,1),(0,2),(1,1),(1,2)])
            generator_check('SELECT user_id,generate_series(1,1000000000) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id DESC LIMIT 1',expected=[(1,1)])
            generator_check('SELECT generate_series(1,1000000000) FROM business.orders WHERE user_id=0 LIMIT 1',expected=[(1,)])
            for mode in ('force_custom_plan', 'force_generic_plan'):
                query('SET plan_cache_mode=' + mode)
                for kind, oid, first in (('integer', 23, 1), ('bigint', 20, 9007199254740992)):
                    last = first + 2
                    for arity in (2, 3):
                        types = ','.join([kind] * arity)
                        parameters = '$1,$2' if arity == 2 else '$1,$2,$3'
                        query(f'PREPARE native_series({types}) AS SELECT v,n '
                              f'FROM generate_series({parameters}) WITH ORDINALITY AS t(v,n) ORDER BY n')
                        if arity == 2:
                            calls = (
                                (f'{first},{last}', [(first, 1), (first + 1, 2), (last, 3)]),
                                (f'{last},{first}', []), ('NULL,3', []), ('1,NULL', []),
                            )
                            final_arguments = '2,2'
                        else:
                            calls = (
                                (f'{first},{last},2', [(first, 1), (last, 2)]),
                                (f'{last},{first},-2', [(last, 1), (first, 2)]),
                                ('NULL,3,0', []), ('1,NULL,2', []), ('1,3,NULL', []), ('3,1,1', []),
                            )
                            final_arguments = '2,2,1'
                        try:
                            for arguments, expected in calls:
                                sql = f'EXECUTE native_series({arguments})'
                                desc = generator_check(sql, expected=expected)
                                offset = 2
                                for expected_oid in (oid, 20):
                                    end = desc.index(b'\0', offset)
                                    assert struct.unpack_from('!I', desc, end + 7)[0] == expected_oid, (sql, desc)
                                    offset = end + 19
                            if arity == 3:
                                rows, errors, _, _ = client.query('EXECUTE native_series(1,3,0)')
                                assert not rows and errors and 'interval cannot be 0' in errors[0]['M'], (rows, errors)
                            generator_check(f'EXECUTE native_series({final_arguments})', expected=[(2, 1)])
                        finally:
                            query('DEALLOCATE native_series')
            for arguments,oids in [('1,3',[23,20]),('1::bigint,3::bigint',[20,20])]:
                desc=generator_check('SELECT * FROM generate_series('+arguments+') WITH ORDINALITY t(v,n) ORDER BY n')
                offset=2;actual_oids=[]
                for _ in range(struct.unpack('!H',desc[:2])[0]):
                    offset=desc.index(b'\0',offset)+1
                    _,_,oid,_,_,_=struct.unpack('!IhIhiH',desc[offset:offset+18]);offset+=18;actual_oids.append(oid)
                assert actual_oids==oids,(actual_oids,oids)
            generator_check('SELECT count(*) FROM (SELECT generate_series(1,3) FROM business.orders WHERE user_id<2) s',expected=[(6,)])
            generator_check('SELECT count(*) FROM (SELECT generate_series(1,3,0) FROM business.orders WHERE user_id<0) s',expected=[(0,)])
            generator_check('SELECT DISTINCT ON(user_id) user_id,generate_series(1,2) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id,v DESC',expected=[(0,2),(1,2)])
            generator_check('SELECT user_id,generate_series(1,3) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id,v LIMIT 2 OFFSET 1',expected=[(0,2),(0,3)])
            query('CREATE ROLE lemo_generator_reader; SET ROLE lemo_generator_reader; PREPARE native_series_acl AS SELECT * FROM generate_series(1,3)')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) FROM PUBLIC; SET ROLE lemo_generator_reader')
            failed('EXECUTE native_series_acl','42501');failed('SELECT * FROM generate_series(1,3) LIMIT 0','42501')
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) TO PUBLIC; SET ROLE lemo_generator_reader')
            generator_check('EXECUTE native_series_acl',expected=[(1,),(2,),(3,)])
            query('DEALLOCATE native_series_acl; RESET ROLE; DROP ROLE lemo_generator_reader')
            rows,errors,_,_=client.query('SELECT count(*) FROM (SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=0) s')
            assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(rows,errors)
            for sql in ['SELECT * FROM generate_series(1,3,0)','SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=0']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(sql,rows,errors)
            rows,errors,_,_=client.query('SELECT generate_series(1,3,0) FROM (SELECT CAST(user_id+2147483647 AS integer) AS x FROM business.orders WHERE user_id=1) s WHERE x>0')
            assert not rows and errors and 'out of range' in errors[0]['M'].lower() and 'interval cannot be 0' not in errors[0]['M'],(rows,errors)
            generator_check('SELECT 7',expected=[(7,)])
            generator_check('SELECT count(*) FROM (SELECT generate_series(1,user_id) FROM business.orders) s',
                            expected=[(499500,)])
            for sql in (
                'SELECT generate_series(1,2),generate_series(1,3)',
                'SELECT * FROM ROWS FROM(generate_series(1,2),generate_series(1,3)) t(a,b)',
            ):
                tags = []
                rows, errors, _, _ = client.query(sql, command_tags=tags)
                assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
                assert not rows and not tags, (sql, rows, tags)
            generator_check('SELECT * FROM ROWS FROM(generate_series(1,1)) AS s(v)', expected=[(1,)])
            (root/'native-generators-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'native streaming integer series; retained single-SRF frontend scope'},indent=2)+'\n')
            print('PASS native streaming integer series and ProjectSet phases',flush=True);return
        if args.case=='native-subqueries':
            query('SET lemo.query_partitions=5')
            # The fixture has NULL amounts at IDs 0, 7 and 14. ID 7 satisfies
            # both disjuncts but must count only once. ID 15 has no match.
            correlated_count = """
                SELECT o.user_id, (SELECT count(*) FROM business.orders i
                    WHERE (i.amount IS NOT DISTINCT FROM o.amount AND i.user_id < 8)
                       OR (i.amount IS NOT DISTINCT FROM o.amount AND i.user_id BETWEEN 7 AND 14))
                FROM business.orders o WHERE o.user_id IN (0, 1, 2, 15)
                ORDER BY o.user_id
            """
            assert query(correlated_count) == [['0','3'],['1','1'],['2','1'],['15','0']]
            ranked_grouped_scalar = """
                SELECT o.user_id, rank() OVER (ORDER BY avg(o.amount::double precision))
                FROM business.orders o WHERE o.user_id BETWEEN 1 AND 3
                GROUP BY o.user_id
                HAVING avg(o.amount::double precision) > 0.9 *
                    (SELECT avg(i.amount::double precision) FROM business.orders i
                     WHERE i.user_id {predicate} GROUP BY i.user_id)
                ORDER BY o.user_id
            """
            assert query(ranked_grouped_scalar.format(predicate='= 1')) == [['1','1'],['2','2'],['3','3']]
            assert query(ranked_grouped_scalar.format(predicate='< 0')) == []
            _, errors, _, _ = client.query(ranked_grouped_scalar.format(predicate='BETWEEN 1 AND 2'))
            assert errors and errors[0]['C'] == '21000' and 'SCALAR_SUBQUERY_TOO_MANY_ROWS' in errors[0]['M'], errors
            distinct_scalar = """
                SELECT o.user_id FROM business.orders o WHERE o.user_id BETWEEN 1 AND 3
                AND o.user_id >= (SELECT DISTINCT {value} FROM business.orders i WHERE {predicate})
                ORDER BY o.user_id
            """
            assert query(distinct_scalar.format(value='i.user_id + 1', predicate='i.user_id = 1')) == [['2'],['3']]
            assert query(distinct_scalar.format(value='i.user_id % 2 + 1', predicate='i.user_id IN (1, 3)')) == [['2'],['3']]
            assert query(distinct_scalar.format(value='i.user_id + 1', predicate='i.user_id < 0')) == []
            _, errors, _, _ = client.query(distinct_scalar.format(value='i.user_id + 1', predicate='i.user_id BETWEEN 1 AND 2'))
            assert errors and errors[0]['C'] == '21000' and 'SCALAR_SUBQUERY_TOO_MANY_ROWS' in errors[0]['M'], errors
            _, errors, _, _ = client.query(distinct_scalar.format(
                value='i.user_id + 9223372036854775807::bigint', predicate='i.user_id = 1'))
            assert errors and 'overflow in addition' in errors[0]['M'].lower(), errors
            assert query(distinct_scalar.format(
                value='i.user_id + 9223372036854775805::bigint', predicate='i.user_id = 1')) == []
            shared_scalar = """
                WITH threshold AS MATERIALIZED (
                    SELECT max(user_id) AS cutoff FROM business.orders WHERE {predicate}
                )
                SELECT o.user_id FROM business.orders o
                WHERE o.user_id >= (SELECT cutoff FROM threshold)
                  AND o.user_id <= (SELECT cutoff FROM threshold)
                ORDER BY o.user_id
            """
            assert query(shared_scalar.format(predicate='user_id BETWEEN 1 AND 3')) == [['3']]
            assert query(shared_scalar.format(predicate='user_id < 0')) == []
            evidence=[]
            def subquery_check(sql,reference=None):
                rows,errors,description,_=client.query(sql)
                if errors:
                    plan,plan_errors,_,_=client.query('EXPLAIN '+sql)
                    raise AssertionError((sql,errors,plan,plan_errors))
                oracle=(reference or sql).replace('business.orders','read_parquet('+literal(file)+')')
                expected=db.execute(oracle).fetchall();assert len(rows)==len(expected),(sql,rows,expected)
                for actual,wanted in zip(rows,expected):
                    assert len(actual)==len(wanted),(sql,actual,wanted)
                    for a,b in zip(actual,wanted):
                        if a is None or b is None:assert a is None and b is None,(sql,actual,wanted)
                        elif isinstance(b,bool):assert a==('t' if b else 'f'),(sql,actual,wanted)
                        elif isinstance(b,(int,float,Decimal)):assert Decimal(a)==Decimal(str(b)),(sql,actual,wanted)
                        else:assert a==str(b),(sql,actual,wanted)
                evidence.append({'sql':sql,'rows':len(rows)})
                return description
            for sql in [
                'SELECT j.n,(SELECT max(v.m) FROM (VALUES (1,10),(2,20)) v(n,m) WHERE v.n=j.n) FROM ((VALUES (1),(2),(3)) l(n) LEFT JOIN (VALUES (1),(2)) r(n) USING(n)) j ORDER BY j.n',
                'SELECT (count(*),max(user_id))=ANY(SELECT k,n FROM (VALUES (4::bigint,3::bigint),(NULL::bigint,3::bigint)) v(k,n)),(count(*),max(user_id))<>ALL(SELECT k,n FROM (VALUES (4::bigint,3::bigint),(NULL::bigint,3::bigint)) v(k,n)) FROM business.orders WHERE user_id<4',
                'SELECT (sum(user_id),count(*))=ANY(SELECT s,n FROM (VALUES (6::bigint,4::bigint),(NULL::bigint,4::bigint)) v(s,n)) FROM business.orders WHERE user_id<4',
                'SELECT user_id,(row_number() OVER(ORDER BY user_id),count(*) OVER())=ANY(SELECT n,c FROM (VALUES (1::bigint,3::bigint),(3::bigint,NULL::bigint)) v(n,c)) FROM business.orders WHERE user_id<3 ORDER BY user_id',
                'SELECT amount IS NULL AS g,count(*) FROM business.orders GROUP BY amount IS NULL HAVING (count(*),max(user_id))=ANY(SELECT count(*),max(user_id) FROM business.orders GROUP BY amount IS NULL) ORDER BY 1',
                "SELECT CASE WHEN user_id<0 THEN abs('-9223372036854775808'::bigint+user_id) ELSE user_id END,(row_number() OVER(ORDER BY user_id),user_id)=ANY(SELECT n,k FROM (VALUES (1::bigint,0::bigint),(3::bigint,2::bigint)) v(n,k)) FROM business.orders WHERE user_id<3 ORDER BY user_id",
                'SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id) AS value FROM business.orders o WHERE o.user_id<4 ORDER BY 1',
                'VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<4)),((SELECT amount FROM business.orders WHERE user_id<0)),(NULL::bigint) ORDER BY 1 NULLS LAST',
                'SELECT n,COALESCE(n,0) FROM (VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<4)),(NULL::bigint)) v(n) ORDER BY 1 NULLS LAST',
                'WITH x(n) AS MATERIALIZED(VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<4)),(NULL::bigint)) SELECT n FROM x ORDER BY 1 NULLS LAST',
                'VALUES ((SELECT count(*) FROM business.orders WHERE user_id<3),EXISTS(SELECT 1 FROM business.orders WHERE user_id=1)),(NULL::bigint,false) ORDER BY 1 NULLS LAST',
                'VALUES ((SELECT 3/2)),(2) ORDER BY 1',
                'VALUES (3/2),(2) ORDER BY 1',
                'VALUES ((SELECT NULL::numeric(8,3))),(NULL::numeric(8,3))',
                'SELECT count(*)=ANY(SELECT n FROM (VALUES (4::bigint),(NULL::bigint)) v(n)),count(*)<ALL(SELECT n FROM (VALUES (5::bigint),(NULL::bigint)) v(n)) FROM business.orders WHERE user_id<4',
                'SELECT user_id,row_number() OVER(ORDER BY user_id)=ANY(SELECT n FROM (VALUES (1::bigint),(3::bigint)) v(n)) FROM business.orders WHERE user_id<3 ORDER BY user_id',
                'SELECT amount IS NULL AS g,count(*) FROM business.orders GROUP BY amount IS NULL HAVING count(*)>ANY(SELECT n FROM (VALUES (2::bigint),(NULL::bigint)) v(n)) ORDER BY 1',
                'SELECT o.user_id,(SELECT count(*) FROM business.orders i WHERE i.user_id<0 AND i.user_id=o.user_id) AS value FROM business.orders o WHERE o.user_id<4 ORDER BY 1',
                'SELECT o.user_id,(SELECT count(*) FROM business.orders i WHERE i.amount IS NOT DISTINCT FROM o.amount) AS value FROM business.orders o WHERE o.user_id<3 ORDER BY 1',
                'SELECT o.user_id,(SELECT amount FROM business.orders i WHERE i.user_id<0) AS value FROM business.orders o WHERE o.user_id<3 ORDER BY 1',
                'SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id AND i.amount IS NOT NULL),NOT EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id<0) FROM business.orders o WHERE o.user_id<4 ORDER BY 1',
                'SELECT o.user_id FROM business.orders o WHERE o.user_id<4 AND o.user_id IN(SELECT i.user_id FROM business.orders i WHERE i.amount IS NOT NULL) ORDER BY 1',
                'SELECT o.user_id,o.amount IN(SELECT n FROM (VALUES (NULL::bigint),(1::bigint)) v(n)),o.amount NOT IN(SELECT i.amount FROM business.orders i WHERE i.user_id<0),o.amount<ALL(SELECT i.amount FROM business.orders i WHERE i.user_id<0),o.amount>ANY(SELECT n FROM (VALUES (NULL::bigint)) v(n)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1',
                'SELECT o.user_id,o.amount<=ALL(SELECT i.amount FROM business.orders i WHERE i.user_id<=o.user_id),o.amount<>ANY(SELECT i.amount FROM business.orders i WHERE i.user_id<=o.user_id) FROM business.orders o WHERE o.user_id<4 ORDER BY 1',
                'SELECT o.user_id,(o.user_id,o.amount) IN(SELECT k,a FROM (VALUES (0::bigint,NULL::bigint),(1::bigint,1::bigint),(NULL::bigint,2::bigint)) v(k,a)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1',
                'SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders o WHERE o.user_id<2 AND EXISTS(SELECT 1 FROM business.orders z WHERE z.user_id=o.user_id)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1',
                'WITH x AS MATERIALIZED(SELECT user_id,amount FROM business.orders WHERE user_id<3) SELECT x.user_id,(SELECT count(*) FROM business.orders i WHERE i.user_id=x.user_id) FROM x ORDER BY 1',
                'SELECT o.user_id,(SELECT max(n) FROM (VALUES (1::bigint),(2::bigint),(NULL::bigint)) v(n) WHERE n<=o.user_id) FROM business.orders o WHERE o.user_id<4 ORDER BY 1',
            ]:
                # Standalone integer VALUES uses PostgreSQL integer division.
                reference = 'VALUES (3//2),(2) ORDER BY 1' if sql == 'VALUES (3/2),(2) ORDER BY 1' else None
                subquery_check(sql,reference)
            # The innermost scalar may reference its immediate enclosing query.
            # This shape skips the b scope to reference a from the next level out.
            skipped_scope = ('SELECT a.user_id,(SELECT max(b.amount) FROM business.orders b WHERE b.user_id='
                             '(SELECT max(c.user_id) FROM business.orders c WHERE c.user_id<=a.user_id)) '
                             'FROM business.orders a WHERE a.user_id<4 ORDER BY 1')
            for statement in (skipped_scope, 'EXPLAIN (FORMAT JSON) ' + skipped_scope):
                rows, errors, _, _ = client.query(statement)
                assert not rows and len(errors) == 1 and errors[0]['C'] == '0A000' and (
                    'native optimizer attribute escapes its input scope' in errors[0]['M']), (statement,rows,errors)
            query('PREPARE native_subquery_cached(bigint) AS SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id AND i.user_id<=$1) FROM business.orders o WHERE o.user_id<3 ORDER BY 1')
            for value in ('1','2'):
                subquery_check('EXECUTE native_subquery_cached('+value+')','SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id AND i.user_id<='+value+') FROM business.orders o WHERE o.user_id<3 ORDER BY 1')
            query('PREPARE native_values_subquery_cached(bigint) AS VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<=$1)),(NULL::bigint) ORDER BY 1 NULLS LAST')
            for value in ('1','2','NULL'):
                subquery_check('EXECUTE native_values_subquery_cached('+value+')','VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<='+value+')),(NULL::bigint) ORDER BY 1 NULLS LAST')
            outcomes=[]
            def check_scalar_cardinality(sql):
                rows,errors,_,_=client.query(sql)
                assert not rows and len(errors)==1 and errors[0]['C']=='21000' and (
                    'SCALAR_SUBQUERY_TOO_MANY_ROWS' in errors[0]['M']),(sql,rows,errors)
                outcomes.append({'sql':sql,'outcome':'native scalar cardinality error'})

            # Catalyst removes the unused subquery after a non-NULL constant.
            # A NULL first argument makes the same scalar subquery mandatory.
            scalar = '(SELECT amount FROM business.orders WHERE user_id<2)'
            unused_scalar = 'VALUES (COALESCE(7::bigint,' + scalar + '))'
            subquery_check(unused_scalar, 'VALUES (7::bigint)')
            outcomes.append({'sql':unused_scalar,'outcome':'constant 7'})
            check_scalar_cardinality('VALUES (COALESCE(NULL::bigint,' + scalar + '))')
            wide_sum = 'SUM(CAST(9223372036854775807 AS bigint))'
            subquery_check('SELECT CAST((SELECT '+wide_sum+' FROM business.orders WHERE user_id<2) AS numeric(38,0))')
            subquery_check('SELECT CAST((SELECT '+wide_sum+' FROM business.orders WHERE user_id<0) AS numeric(38,0))')
            check_scalar_cardinality('SELECT CAST((SELECT '+wide_sum+
                                     ' FROM business.orders WHERE user_id<2 GROUP BY user_id) AS numeric(38,0))')
            for sql in [
                'VALUES (CASE WHEN true THEN 7::bigint ELSE (SELECT amount FROM business.orders WHERE user_id<2) END)',
                'SELECT n FROM (VALUES (7::bigint),((SELECT amount FROM business.orders WHERE user_id<2))) v(n) LIMIT 0',
                'SELECT n FROM (VALUES (7::bigint),((SELECT amount FROM business.orders WHERE user_id<2))) v(n) LIMIT 1',
            ]:
                oracle=sql.replace('business.orders','read_parquet('+literal(file)+')')
                try:db.execute(oracle).fetchall();oracle_error=None
                except duckdb.Error as failure:oracle_error=str(failure)
                if oracle_error is None:subquery_check(sql);outcomes.append({'sql':sql,'outcome':'rows'})
                else:
                    assert 'more than one row' in oracle_error.lower(), (sql, oracle_error)
                    check_scalar_cardinality(sql)
            body='SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id) AS scalar_value,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id) AS present FROM business.orders o WHERE o.user_id<3 ORDER BY 1'
            statement=b'native_subquery_describe'
            client.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,(errors,statement_desc)
            for mode in ('force_generic_plan','force_custom_plan'):
                query('SET plan_cache_mode='+mode);portal=('subqueries_'+mode).encode()
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,portal_desc,_=client.read_until(b'Z');assert not errors and portal_desc==statement_desc and len(rows)==3,(mode,errors,rows,portal_desc,statement_desc)
            query('SET plan_cache_mode=auto')
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(user_id) ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            assert query('SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id) FROM business.orders o WHERE o.user_id=1')==[['1','t']]
            _,errors,_,_=client.query('SELECT (SELECT max(i.amount) FROM business.orders i) FROM business.orders o WHERE o.user_id=1');assert errors and errors[0]['C']=='42501',errors
            query('RESET ROLE; GRANT SELECT(amount) ON business.orders TO lemo_reader; SET ROLE lemo_reader; PREPARE nested_acl AS SELECT (SELECT max(i.amount) FROM business.orders i) FROM business.orders o WHERE o.user_id=1')
            query('RESET ROLE; REVOKE SELECT(amount) ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
            _,errors,_,_=client.query('EXECUTE nested_acl');assert errors and errors[0]['C']=='42501',errors
            query('RESET ROLE; DEALLOCATE nested_acl; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            check_scalar_cardinality('SELECT (SELECT amount FROM business.orders WHERE user_id<2) FROM business.orders o WHERE user_id=1')
            assert query('SELECT count(*) FROM business.orders')==[['1000']]
            physical=json.loads(query('EXPLAIN (FORMAT JSON) '+body)[0][0])[0]
            assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
            stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT lemo_execution_stats()')[0][0].split())}
            assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
            (root/'native-subqueries-acceptance.json').write_text(json.dumps({'queries':evidence,'outcomes':outcomes,'stats':stats},indent=2)+'\n')
            print('PASS native subqueries, lexical correlation, NULL/empty and cardinality',flush=True)
            return
        if args.case=='native-relations':
            query('SET lemo.query_partitions=5')
            evidence=[]
            def relation_check(sql):
                rows,errors,description,_=client.query(sql);assert not errors,(sql,errors)
                oracle=sql.replace('business.orders','read_parquet('+literal(file)+')').replace('business.money','read_parquet('+literal(money)+')')
                expected=db.execute(oracle).fetchall();assert len(rows)==len(expected),(sql,rows,expected)
                def canonical(row):
                    return tuple(None if value is None else Decimal(str(value)) for value in row)
                assert [canonical(row) for row in rows]==[canonical(row) for row in expected],(sql,rows,expected)
                evidence.append({'sql':sql,'rows':len(rows)})
                return description
            for sql in [
                'SELECT a.n,b.m FROM (VALUES (1),(2)) a(n) CROSS JOIN (VALUES (10),(20)) b(m) ORDER BY 1,2',
                'SELECT a.n,b.m FROM (VALUES (1),(1),(NULL::integer)) a(n) CROSS JOIN (VALUES (10),(NULL::integer)) b(m) ORDER BY 1 NULLS LAST,2 NULLS LAST',
                'SELECT a.n,b.m FROM (VALUES (1),(2)) a(n) CROSS JOIN (SELECT m FROM (VALUES (10)) v(m) WHERE false) b ORDER BY 1,2',
                'SELECT a.user_id,b.user_id FROM business.orders a,business.orders b WHERE a.user_id<2 AND b.user_id<2 ORDER BY 1,2',
                'SELECT * FROM (VALUES (1::bigint,10),(1,11),(NULL,30)) l(n,a) FULL JOIN (VALUES (1::bigint,50),(2,60),(NULL,70)) r(n,b) USING(n) ORDER BY n NULLS LAST,a NULLS LAST,b NULLS LAST',
                'SELECT l.user_id,r.amount FROM business.orders l LEFT JOIN business.orders r USING(user_id) WHERE l.user_id<3 ORDER BY 1,2 NULLS LAST',
                'SELECT user_id,amount FROM business.orders l NATURAL JOIN business.orders r WHERE user_id<4 ORDER BY 1',
                'SELECT j.user_id FROM (business.orders l FULL JOIN business.orders r USING(user_id)) j WHERE j.user_id<3 ORDER BY 1',
                'SELECT j.n,CAST(coalesce(j.a,j.b) AS numeric(8,2)) FROM ((VALUES (1,10),(NULL::integer,30)) l(n,a) FULL JOIN (VALUES (1,50),(2,60)) r(n,b) USING(n)) j ORDER BY j.n NULLS LAST,j.a NULLS LAST,j.b NULLS LAST',
                'SELECT n FROM (VALUES (1::integer),(2),(2147483647)) l(n) FULL JOIN (VALUES (1.25::numeric(8,2)),(2.00::numeric(8,2))) r(n) USING(n) ORDER BY 1',
                'SELECT DISTINCT ON (n) n,v FROM (VALUES (1,10),(1,20),(2,30),(NULL,1),(NULL,2)) t(n,v) ORDER BY n NULLS LAST,v DESC',
                'SELECT DISTINCT ON (user_id%3) user_id%3 AS k,amount FROM business.orders WHERE user_id<12 ORDER BY user_id%3,amount DESC NULLS LAST,user_id',
                'SELECT DISTINCT ON (user_id%3) amount FROM business.orders WHERE user_id<12 ORDER BY user_id%3,amount DESC NULLS LAST,user_id LIMIT 2 OFFSET 1',
                'SELECT DISTINCT ON (k,n) k,n,v FROM (VALUES (1,1,10),(1,1,20),(1,2,30),(2,NULL,40),(2,NULL,50)) t(k,n,v) ORDER BY k,n NULLS LAST,v DESC',
            ]:relation_check(sql)
            body='SELECT DISTINCT ON (n) n,v FROM (VALUES (1.250,10),(1.250,20),(2.500,30)) t(n,v) ORDER BY n,v DESC'
            statement=b'native_relations_describe'
            client.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,(errors,statement_desc)
            for mode in ('force_generic_plan','force_custom_plan'):
                query('SET plan_cache_mode='+mode);portal=('relations_'+mode).encode()
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,portal_desc,_=client.read_until(b'Z');assert not errors and portal_desc==statement_desc and rows==[['1.250','20'],['2.500','30']],(mode,errors,rows,portal_desc,statement_desc)
            query('SET plan_cache_mode=auto')
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(user_id) ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            assert query('SELECT user_id FROM business.orders l JOIN business.orders r USING(user_id) WHERE user_id=1')==[['1']]
            _,errors,_,_=client.query('SELECT amount FROM business.orders l NATURAL JOIN business.orders r WHERE user_id=1')
            assert errors and errors[0]['C']=='42501',errors
            query('PREPARE relation_acl AS SELECT user_id FROM business.orders l JOIN business.orders r USING(user_id) WHERE user_id=1')
            query('RESET ROLE; REVOKE SELECT(user_id) ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
            _,errors,_,_=client.query('EXECUTE relation_acl');assert errors and errors[0]['C']=='42501',errors
            query('RESET ROLE; DEALLOCATE relation_acl; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            _,errors,_,_=client.query('SELECT DISTINCT ON (user_id) user_id,amount FROM business.orders ORDER BY amount')
            assert errors and errors[0]['C']=='42P10',errors
            physical=json.loads(query('EXPLAIN (FORMAT JSON) '+body)[0][0])[0]
            assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
            stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT lemo_execution_stats()')[0][0].split())}
            assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
            (root/'native-relations-acceptance.json').write_text(json.dumps({'queries':evidence,'stats':stats},indent=2)+'\n')
            print('PASS native CROSS/USING/NATURAL/DISTINCT ON and Describe/cache',flush=True)
            return
        if args.case=='native-values':
            query('SET lemo.query_partitions=5')
            evidence=[]
            def native_values_check(sql,reference=None):
                rows,errors,description,_=client.query(sql)
                assert not errors,(sql,errors)
                expected=db.execute(reference or sql.replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
                assert len(rows)==len(expected),(sql,rows,expected)
                for actual,wanted in zip(rows,expected):
                    assert len(actual)==len(wanted),(sql,actual,wanted)
                    for a,b in zip(actual,wanted):
                        if a is None or b is None:assert a is None and b is None,(sql,actual,wanted)
                        elif isinstance(b,bool):assert a==('t' if b else 'f'),(sql,actual,wanted)
                        elif isinstance(b,(int,float,Decimal)):assert Decimal(a)==Decimal(str(b)),(sql,actual,wanted)
                        else:assert a==str(b),(sql,actual,wanted)
                offset=2;types=[]
                for _ in range(struct.unpack('!H',description[:2])[0]):
                    offset=description.index(b'\0',offset)+1
                    _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18;types.append((oid,typmod))
                evidence.append({'sql':sql,'rows':len(rows),'fields':types})
                return rows,types
            for sort_key in ('column2', '2'):
                for direction, expected in (
                    ('ASC NULLS LAST', [["3", "a"], ["1", "z"], ["2", None]]),
                    ('DESC NULLS FIRST', [["2", None], ["1", "z"], ["3", "a"]]),
                ):
                    sql = f"VALUES (1,'z'::TEXT),(2,NULL),(3,'a') ORDER BY {sort_key} {direction}"
                    assert query(sql) == expected, sql
            for clause, expected in (
                ('LIMIT ALL', [["1"], ["2"], ["3"]]),
                ('LIMIT NULL OFFSET 1', [["2"], ["3"]]),
                ('LIMIT 2 OFFSET NULL', [["1"], ["2"]]),
                ('OFFSET 3 ROWS FETCH NEXT 1 ROW ONLY', []),
            ):
                sql = f"VALUES (3),(1),(2) ORDER BY column1 {clause}"
                assert query(sql) == expected, sql
            for clause, expected in (
                ("ORDER BY 1 NULLS LAST FETCH FIRST 1 ROW WITH TIES", [("1", "a"), ("1", "b")]),
                ("ORDER BY 1 NULLS FIRST FETCH FIRST 1 ROW WITH TIES", [(None, "n"), (None, "m")]),
                ("ORDER BY 1 DESC NULLS LAST OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES",
                 [("1", "a"), ("1", "b")]),
                ("ORDER BY 1 FETCH FIRST 0 ROWS WITH TIES", []),
            ):
                sql = f"VALUES (1,'a'::TEXT),(2,'c'),(1,'b'),(NULL,'n'),(NULL,'m') {clause}"
                assert Counter(map(tuple, query(sql))) == Counter(expected), sql
            for limit, expected in ((1, [["2", "b"]]), (0, [])):
                sql = (
                    "VALUES (1,'a'::TEXT),(3,'c'),(2,'b') "
                    f"ORDER BY column1 DESC LIMIT {limit} OFFSET 1"
                )
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == expected and description, (sql, rows, errors)
                assert struct.unpack_from("!H", description)[0] == 2, (sql, description)
                offset = 2
                types = []
                for name, oid in ((b"column1", 23), (b"column2", 25)):
                    end = description.index(b"\0", offset)
                    assert description[offset:end] == name, (sql, description)
                    _, _, actual_oid, _, typmod, _ = struct.unpack_from("!IhIhiH", description, end + 1)
                    assert actual_oid == oid, (sql, description)
                    types.append((actual_oid, typmod))
                    offset = end + 19
                evidence.append({"sql": sql, "rows": len(rows), "fields": types})
            for sql in [
                'VALUES (NULL::numeric),(1.25),(-3000.125) ORDER BY 1 NULLS LAST',
                'SELECT n+0.125 AS computed FROM (VALUES (1.25),(2.500),(NULL::numeric)) v(n) ORDER BY 1 NULLS LAST',
                'SELECT n/2 AS quotient FROM (VALUES (1),(2),(NULL::integer)) v(n) ORDER BY 1 NULLS LAST',
                'WITH x(n) AS (VALUES (1.250),(2.500),(NULL::numeric)) SELECT n*2 FROM x ORDER BY 1 NULLS LAST',
                'SELECT count(*),avg(n),sum(n),min(n),max(n) FROM (VALUES (1.250),(2.500),(NULL::numeric)) v(n)',
                'SELECT n,row_number() OVER(ORDER BY n) FROM (VALUES (1.250),(2.500)) v(n) ORDER BY n',
                'SELECT n FROM (VALUES (1.250),(2.500)) v(n) WHERE false',
                'SELECT n FROM (VALUES (NULL::numeric),(NULL::numeric)) v(n)',
                'SELECT v.n,o.amount FROM (VALUES (1::bigint),(2),(NULL::bigint)) v(n) LEFT JOIN business.orders o ON v.n=o.user_id ORDER BY v.n NULLS LAST',
                'SELECT n FROM (VALUES (1.250),(2.500)) v(n) UNION ALL SELECT n FROM (VALUES (3.125)) w(n) ORDER BY 1',
            ]:native_values_check(sql)
            for sql, oid in (
                ('VALUES (1::SMALLINT),(2::INTEGER),(NULL::INTEGER) ORDER BY 1 NULLS LAST', 23),
                ('VALUES (1::INTEGER),(2::BIGINT),(NULL::BIGINT) ORDER BY 1 NULLS LAST', 20),
                ('VALUES (1::INTEGER),(2.25::NUMERIC(8,2)),(NULL::NUMERIC) ORDER BY 1 NULLS LAST', 1700),
                ('VALUES (1.25::REAL),(2.5::DOUBLE PRECISION),(NULL::DOUBLE PRECISION) ORDER BY 1 NULLS LAST', 701),
                ('VALUES (TRUE),(FALSE),(NULL::BOOLEAN) ORDER BY 1 NULLS LAST', 16),
                ("VALUES ('a'::TEXT),('你好'),(NULL::TEXT) ORDER BY 1 NULLS LAST", 25),
                ('VALUES (NULL),(1::SMALLINT),(2::INTEGER) ORDER BY 1 NULLS FIRST', 23),
                ('VALUES (NULL),(1::INTEGER),(2::BIGINT) ORDER BY 1 NULLS FIRST', 20),
                ('VALUES (NULL),(1.25::REAL),(2.5::DOUBLE PRECISION) ORDER BY 1 NULLS FIRST', 701),
                ('VALUES (NULL),(TRUE),(FALSE) ORDER BY 1 NULLS FIRST', 16),
                ("VALUES (NULL),('a'::TEXT),('你好') ORDER BY 1 NULLS FIRST", 25),
                ("VALUES (NULL),(DATE '2024-02-29'),(DATE '2024-03-01') ORDER BY 1 NULLS FIRST", 1082),
                ("VALUES (NULL),(TIME '01:02:03.123456'),(TIME '02:03:04.123456') ORDER BY 1 NULLS FIRST", 1083),
                ("VALUES (NULL),(TIMESTAMP '2024-02-29 01:02:03.123456'),"
                 "(TIMESTAMP '2024-03-01 00:00:00') ORDER BY 1 NULLS FIRST", 1114),
                ("VALUES (NULL),('00000000-0000-0000-0000-000000000001'::UUID),"
                 "('00000000-0000-0000-0000-000000000002'::UUID) ORDER BY 1 NULLS FIRST", 2950),
                ("VALUES (NULL),(1::INTEGER),(2.25::NUMERIC(8,2)) ORDER BY 1 NULLS FIRST", 1700),
            ):
                _, types = native_values_check(sql)
                assert len(types) == 1 and types[0][0] == oid, (sql, types, oid)
            bytea_sql = r"VALUES (NULL),('\x00ff'::BYTEA) ORDER BY 1 NULLS FIRST"
            rows, errors, description, _ = client.query(bytea_sql)
            assert not errors and rows == [[None], [r'\x00ff']] and description, (bytea_sql, rows, errors)
            field = description.index(b'\0', 2) + 1
            assert struct.unpack_from('!I', description, field + 6)[0] == 17, (bytea_sql, description)
            for sql in ("VALUES (NULL),(NULL)", "SELECT x FROM (VALUES (NULL),(NULL)) AS v(x)"):
                rows, types = native_values_check(sql)
                assert rows == [[None], [None]] and [field[0] for field in types] == [25], (sql, rows, types)

            initial_zone = query("SHOW TimeZone")[0][0]
            query("SET TIME ZONE 'UTC'")
            try:
                sql = ("VALUES (NULL),(TIMESTAMP WITH TIME ZONE '2024-03-01 00:00:00.123456+01') "
                       "ORDER BY 1 NULLS FIRST")
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [[None], ['2024-02-29 23:00:00.123456+00']], (sql, rows, errors)
                field = description.index(b'\0', 2) + 1
                assert struct.unpack_from('!I', description, field + 6)[0] == 1184, (sql, description)
            finally:
                query("SET TIME ZONE " + literal(initial_zone))
            for kind, oid in (
                ("SMALLINT", 21), ("INTEGER", 23), ("BIGINT", 20),
                ("NUMERIC(12,2)", 1700), ("REAL", 700), ("DOUBLE PRECISION", 701),
                ("BOOLEAN", 16), ("TEXT", 25), ("BYTEA", 17), ("UUID", 2950),
                ("DATE", 1082), ("TIME", 1083), ("TIMESTAMP", 1114), ("TIMESTAMPTZ", 1184),
            ):
                sql = f"VALUES (NULL::{kind}),(NULL::{kind})"
                rows, types = native_values_check(sql, reference="VALUES (NULL),(NULL)")
                assert rows == [[None], [None]] and [field[0] for field in types] == [oid], (sql, rows, types)
                empty = f"SELECT value FROM ({sql}) AS v(value) WHERE FALSE"
                tags = []
                rows, errors, description, _ = client.query(empty, command_tags=tags)
                assert not errors and rows == [], (empty, rows, errors)
                assert tags == ["SELECT 0"], (empty, tags)
                assert struct.unpack_from("!H", description)[0] == 1, (empty, description)
                end = description.index(b"\0", 2)
                assert description[2:end] == b"value", (empty, description)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (empty, description)
            decimals = (
                "VALUES (1.25::NUMERIC(8,2),CAST(-0.125 AS NUMERIC(12,3))),"
                "(NULL::NUMERIC(8,2),NULL::NUMERIC(12,3))"
            )
            decimal_types = [(1700, (8 << 16) + 6), (1700, (12 << 16) + 7)]
            for sql in (
                decimals + " ORDER BY 1 NULLS LAST",
                f"SELECT a,b FROM ({decimals}) AS v(a,b) ORDER BY a NULLS LAST",
                f"SELECT a,b FROM ({decimals}) AS v(a,b) WHERE FALSE",
                *(
                    f"WITH v(a,b) AS {modifier}({decimals}) SELECT a,b FROM v{suffix}"
                    for modifier in ("", "MATERIALIZED ", "NOT MATERIALIZED ")
                    for suffix in (" ORDER BY a NULLS LAST", " WHERE FALSE")
                ),
            ):
                _, types = native_values_check(sql)
                assert types == decimal_types, (sql, types)
            narrow = "9007199254740993.25::NUMERIC(18,2)"
            wide = "9007199254740993.251::NUMERIC(19,3)"
            for first, second in ((narrow, wide), (wide, narrow)):
                sql = f"VALUES ({first}),({second}),(NULL) ORDER BY 1 NULLS LAST"
                result, fields = native_values_check(sql)
                assert len(fields) == 1 and fields[0][0] == 1700, (sql, fields)
                assert result[2] == [None], (sql, result)
                assert [Decimal(row[0]) for row in result[:2]] == [
                    Decimal("9007199254740993.25"), Decimal("9007199254740993.251"),
                ], (sql, result)
            for sql, oids in (
                (
                    "VALUES (1,NULL,1.25::REAL,'你好'::TEXT), "
                    "(2,9007199254740993::BIGINT,2.5::DOUBLE PRECISION,NULL) ORDER BY 1",
                    [23, 20, 701, 25],
                ),
                (
                    "SELECT flag,k,day FROM (VALUES (1,TRUE,1::SMALLINT,NULL), "
                    "(2,NULL,2::INTEGER,DATE '2024-02-29')) AS v(id,flag,k,day) ORDER BY id",
                    [16, 23, 1082],
                ),
            ):
                _, types = native_values_check(sql)
                assert [oid for oid, _ in types] == oids, (sql, types, oids)
            for sql in (
                "SELECT v.* FROM (VALUES (1,2)) AS v(x,x)",
                "WITH v(x,x) AS (VALUES (1,2)) SELECT v.* FROM v",
            ):
                assert query(sql) == [["1", "2"]], sql
            for sql, state in (
                ("VALUES (1),(2,3)", "42601"),
                ("SELECT * FROM (VALUES (1,2),(3)) AS v(a,b)", "42601"),
                ("SELECT v.x FROM (VALUES (1,2)) AS v(x,x)", "42702"),
                ("WITH v(x,x) AS (VALUES (1,2)) SELECT v.x FROM v", "42702"),
                ("SELECT * FROM (VALUES (1,2)) AS v(a,b,c)", "42P10"),
                ("WITH v(a,b,c) AS (VALUES (1,2)) SELECT * FROM v", "42P10"),
                ("WITH v AS (VALUES (1,2)) SELECT * FROM v AS named(a,b,c)", "42P10"),
                ("VALUES (1,2) ORDER BY 0", "42P10"),
                ("VALUES (1),(2) LIMIT -1", "2201W"),
                ("VALUES (1),(2) OFFSET -1", "2201X"),
                ("VALUES (1,2) ORDER BY 3", "42P10"),
                ("VALUES (1,2) ORDER BY column3", "42703"),
                ("VALUES (1),(TRUE)", "42804"),
                ("SELECT * FROM (VALUES (1,DATE '2024-02-29'),(2,FALSE)) AS v(k,x)", "42804"),
            ):
                rows, errors, description, _ = client.query(sql)
                assert not rows and not description and [error['C'] for error in errors] == [state], (
                    sql, rows, errors, description,
                )
                assert query('VALUES (1)') == [['1']]
                evidence.append({'sql': sql, 'rows': 0, 'sqlstate': state})
            _,types=native_values_check('SELECT n/2 AS quotient FROM (VALUES (1),(2)) v(n) ORDER BY 1')
            assert types[0][0]==701,types
            query('PREPARE native_values_cached(numeric) AS SELECT n+0.125 FROM (VALUES ($1::numeric(8,3)),(NULL::numeric(8,3))) v(n) ORDER BY 1 NULLS LAST')
            for value in ('1.250','-2.125'):
                native_values_check('EXECUTE native_values_cached('+value+')','SELECT n+0.125 FROM (VALUES ('+value+'::DECIMAL(8,3)),(NULL::DECIMAL(8,3))) v(n) ORDER BY 1 NULLS LAST')
            statement=b'native_values_describe';body='SELECT n+0.125 AS computed,n/2 AS quotient FROM (VALUES (1.250),(2.500),(NULL::numeric)) v(n) ORDER BY 1 NULLS LAST'
            client.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,(errors,statement_desc)
            for mode in ('force_generic_plan','force_custom_plan'):
                query('SET plan_cache_mode='+mode)
                portal=('native_values_'+mode).encode()
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,portal_desc,_=client.read_until(b'Z')
                assert not errors and portal_desc==statement_desc and len(rows)==3,(mode,errors,portal_desc,statement_desc,rows)
            query('SET plan_cache_mode=auto')
            physical=json.loads(query('EXPLAIN (FORMAT JSON) SELECT n FROM (VALUES (1),(2)) v(n)')[0][0])[0]
            assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
            stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT lemo_execution_stats()')[0][0].split())}
            assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
            (root/'native-values-acceptance.json').write_text(json.dumps({'queries':evidence,'stats':stats},indent=2)+'\n')
            print('PASS native VALUES Binder types, Describe/cache and Worker execution',flush=True)
            return
        if args.case in NATIVE_QUERY_CASES:
            query('SET lemo.query_partitions=5')
            from pg_native_query_checks import make_checks
            assert_composition, native_stats, distributed_explain, native_expected, numeric_bag, native_ordered_expected, native_advanced_check, sql, expected = make_checks(
                query=query, db=db, file=file, native_files=native_files, root=root, explain_native=explain_native, literal=literal)
            if args.case=='native-query':
                from pg_native_query_core import run_core
                run_core(assert_composition=assert_composition, client=client, db=db, distributed_explain=distributed_explain, expected=expected, explain_native=explain_native, failed=failed, file=file, literal=literal, native_expected=native_expected, native_files=native_files, numeric_bag=numeric_bag, query=query, root=root, sql=sql)
            elif args.case=='native-query-ordering':
                from pg_native_query_ordering import run_ordering
                run_ordering(assert_composition=assert_composition, db=db, distributed_explain=distributed_explain, execute_native=execute_native, explain_native=explain_native, failed=failed, file=file, literal=literal, native_ordered_expected=native_ordered_expected, query=query, root=root, sql=sql, cte_source_file=typed, observed_native_plan=observed_native_plan)
            elif args.case=='native-query-protocol':
                from pg_native_query_protocol import run_protocol
                run_protocol(client=client, distributed_explain=distributed_explain, expected=expected, query=query, root=root, sql=sql)
            elif args.case=='native-query-scalars':
                from pg_native_query_scalars import run_scalars
                run_scalars(client=client, literal=literal, native_expected=native_expected, query=query)
            elif args.case=='native-query-parameters':
                from pg_native_query_parameters import run_parameters
                run_parameters(client=client, failed=failed, literal=literal, native_expected=native_expected, query=query)
            elif args.case=='native-query-types':
                from pg_native_query_types import run_scalar_types
                run_scalar_types(client=client, quote_sql=literal, query=query)
            elif args.case=='native-query-type-values':
                from pg_native_query_types import run_bound_types
                run_bound_types(client=client, query=query)
            elif args.case=='native-query-type-sets':
                from pg_native_query_types import check_basic_set_result_types
                check_basic_set_result_types(client)
            elif args.case=='native-query-type-joins':
                from pg_native_query_types import run_join_types
                run_join_types(client=client, query=query)
            elif args.case=='native-query-type-scopes':
                from pg_native_query_types import run_scope_types
                run_scope_types(client=client, query=query)
            elif args.case=='native-query-type-wire':
                from pg_native_query_types import run_wire_types
                run_wire_types(client=client, db=db, file=file, literal=literal, query=query)
            elif args.case=='native-query-joins':
                from pg_native_query_joins import run_joins
                run_joins(assert_composition=assert_composition, distributed_explain=distributed_explain, failed=failed, literal=literal, native_expected=native_expected, native_ordered_expected=native_ordered_expected, numeric_bag=numeric_bag, query=query)
            elif args.case=='native-query-join-keys':
                from pg_native_query_join_keys import run_join_keys
                run_join_keys(distributed_explain=distributed_explain, native_expected=native_expected, native_ordered_expected=native_ordered_expected, numeric_bag=numeric_bag, query=query, query_errors=lambda sql: client.query(sql)[1])
            elif args.case=='native-query-inner-join-lineage':
                from pg_native_query_join_trees import run_inner_partition_lineage
                run_inner_partition_lineage(distributed_explain=distributed_explain, native_expected=native_expected,
                                            numeric_bag=numeric_bag, query=query)
            elif args.case=='native-query-join-trees':
                from pg_native_query_join_trees import run_join_trees
                run_join_trees(assert_composition=assert_composition, distributed_explain=distributed_explain, failed=failed, literal=literal, native_expected=native_expected, native_ordered_expected=native_ordered_expected, numeric_bag=numeric_bag, query=query)
            elif args.case=='native-query-ordered-exists':
                from pg_native_query_scopes import run_ordered_exists
                run_ordered_exists(distributed_explain=distributed_explain, native_expected=native_expected,
                                   numeric_bag=numeric_bag, query=query)
            elif args.case=='native-query-scopes':
                from pg_native_query_scopes import run_scopes
                run_scopes(assert_composition=assert_composition, client=client, distributed_explain=distributed_explain, failed=failed, inspected_native_plan=inspected_native_plan, literal=literal, native_expected=native_expected, native_ordered_expected=native_ordered_expected, numeric_bag=numeric_bag, query=query, root=root)
            elif args.case=='native-query-set-operations':
                from pg_native_query_set_operations import run_set_operations
                run_set_operations(assert_composition=assert_composition, distributed_explain=distributed_explain, literal=literal, native_expected=native_expected, native_ordered_expected=native_ordered_expected, numeric_bag=numeric_bag, query=query)
            elif args.case=='native-query-windows':
                from pg_native_query_windows import run_windows
                run_windows(assert_composition=assert_composition, client=client, distributed_explain=distributed_explain, file=file, literal=literal, native_baseline=native_baseline, native_expected=native_expected, native_files=native_files, native_ordered_expected=native_ordered_expected, numeric_bag=numeric_bag, query=query, root=root)
            elif args.case=='native-query-window-values':
                from pg_native_query_window_values import run_window_values
                run_window_values(assert_composition=assert_composition, client=client, db=db,
                                  distributed_explain=distributed_explain, execute_native=execute_native,
                                  explain_native=explain_native, literal=literal, native_advanced_check=native_advanced_check,
                                  native_files=native_files, observed_native_plan=observed_native_plan,
                                  query=query, root=root, window_source_file=typed)
            elif args.case=='native-query-range':
                from pg_native_query_range import run_range
                run_range(assert_composition=assert_composition, client=client, literal=literal, native_advanced_check=native_advanced_check, native_expected=native_expected, native_files=native_files, native_oracle=native_oracle, query=query, root=root)
            elif args.case=='native-query-aggregates':
                from pg_native_query_aggregates import run_aggregates
                run_aggregates(assert_composition=assert_composition, client=client, db=db, distributed_explain=distributed_explain, execute_native=execute_native, explain_native=explain_native, literal=literal, native_advanced_check=native_advanced_check, observed_native_plan=observed_native_plan, query=query, root=root)
            elif args.case=='native-query-grouping-sets':
                from pg_native_query_grouping_sets import run_grouping_sets
                run_grouping_sets(assert_composition=assert_composition, client=client, db=db, execute_native=execute_native, explain_native=explain_native, literal=literal, native_advanced_check=native_advanced_check, observed_native_plan=observed_native_plan, query=query, root=root)
            elif args.case=='native-query-counts':
                from pg_native_query_counts import run_counts
                run_counts(assert_composition=assert_composition, client=client, literal=literal, native_advanced_check=native_advanced_check, query=query)
            elif args.case=='native-query-aggregate-execution':
                from pg_native_query_aggregate_execution import run_aggregate_execution
                run_aggregate_execution(assert_composition=assert_composition, client=client, db=db, distributed_explain=distributed_explain, file=file, literal=literal, native_expected=native_expected, native_files=native_files, native_stats=native_stats, query=query)
            print('PASS native PG scenario '+args.case,flush=True)
            (root/'native-query-scenario.json').write_text(json.dumps({'case':args.case,'status':'passed','partitions':5,'workers':2},indent=2)+'\n')
            return
        if args.case=='network-frontend-boundaries':
            assert query('/* PG comment */ SELECT o."user_id" AS "Key",o.amount AS "a""b" FROM business.orders o WHERE ((o.amount>=10)) ORDER BY o.user_id LIMIT 3')==[['10','10'],['11','11'],['12','12']]
            assert query('SELECT o.user_id,COUNT(*) AS n FROM business.orders o -- line comment\n GROUP BY o.user_id ORDER BY o.user_id LIMIT 2')==[['0','1'],['1','1']]
            assert query("SELECT DATE '2024-03-01' - DATE '2024-02-29'") == [['1']]
            failed("SELECT day - DATE '2026-10-22' FROM business.items WHERE id=1", '0A000')
            assert query('SELECT day - 1 FROM business.items WHERE id=1') == [['2026-10-22']]
            for sql in (
                'SELECT label COLLATE "C" FROM business.items WHERE id=1',
                'SELECT label FROM business.items WHERE id=1 ORDER BY label COLLATE "C"',
            ):
                failed(sql, '0A000')
            assert query('SELECT label FROM business.items WHERE id=1 ORDER BY label') == [['你好']]
            original_search_path = query('SHOW search_path')[0][0]
            namespace_sql = 'SELECT CURRENT_SCHEMA, CURRENT_CATALOG'
            schemas_sql = 'SELECT current_schemas(false), current_schemas(true)'
            original_schemas = query(schemas_sql)
            original_namespace = query(namespace_sql)
            assert original_namespace[0][1] == query('SELECT current_database()')[0][0]
            database_name = original_namespace[0][1]
            qualified = 'SELECT user_id FROM business.orders WHERE user_id=1'
            unqualified = 'SELECT user_id FROM orders WHERE user_id=1'
            try:
                query("SET search_path TO ''")
                assert query(namespace_sql) == [[None, database_name]]
                assert query(schemas_sql) == [['{}', '{pg_catalog}']]
                assert query('SELECT current_database()') == [[database_name]]
                failed(unqualified, '42P01')
                assert query(qualified) == [['1']]
                query('SET search_path TO pg_catalog')
                assert query(namespace_sql) == [['pg_catalog', database_name]]
                assert query(schemas_sql) == [['{pg_catalog}', '{pg_catalog}']]
                failed(unqualified, '42P01')
                assert query(qualified) == [['1']]
                query("SET SCHEMA 'absent_search_path_fixture'")
                assert query('SHOW search_path') == [['absent_search_path_fixture']]
                assert query(namespace_sql) == [[None, database_name]]
                assert query(schemas_sql) == [['{}', '{pg_catalog}']]
                failed(unqualified, '42P01')
                assert query(qualified) == [['1']]
                query("SET SCHEMA 'business'")
                assert query(namespace_sql) == [['business', database_name]]
                assert query(schemas_sql) == [['{business}', '{pg_catalog,business}']]
                assert query(unqualified) == query(qualified) == [['1']]
            finally:
                query("SELECT pg_catalog.set_config('search_path'," + literal(original_search_path) + ",false)")
            assert query('SHOW search_path') == [[original_search_path]]
            assert query(namespace_sql) == original_namespace
            assert query(schemas_sql) == original_schemas
            query('CREATE SCHEMA sql_path_fixture')
            for arguments in ("NULL,'orders','items'", "'sql_path_fixture',NULL,'items'",
                              "'sql_path_fixture','orders',NULL"):
                assert query(f'SELECT pg_catalog.lemo_source_ddl({arguments})') == [[None]], arguments
            for arguments in ("'','orders','items'", "'sql_path_fixture','','items'",
                              "'sql_path_fixture','orders',''"):
                failed(f'SELECT pg_catalog.lemo_source_ddl({arguments})', '0A000')
            query('CREATE ROLE sql_source_ddl_reader')
            query('SET ROLE sql_source_ddl_reader')
            try:
                failed("SELECT pg_catalog.lemo_source_ddl('sql_path_fixture','orders','items')", '42501')
            finally:
                query('RESET ROLE')
                query('DROP ROLE sql_source_ddl_reader')
            quoted_ddl = query("SELECT pg_catalog.lemo_source_ddl('sql_path_fixture','Order Items','items')")[0][0]
            assert 'sql_path_fixture."Order Items"' in quoted_ddl, quoted_ddl
            query(quoted_ddl)
            assert query('SELECT COUNT(*) FROM sql_path_fixture."Order Items"') == [['23']]
            query('DROP FOREIGN TABLE sql_path_fixture."Order Items"')
            alias_ddl = query("SELECT pg_catalog.lemo_source_ddl('sql_path_fixture','orders','items')")[0][0]
            query(alias_ddl)
            query('SET search_path TO business,sql_path_fixture')
            query('PREPARE path_count AS SELECT COUNT(*) FROM orders')
            query('PREPARE path_qualified_count AS SELECT COUNT(*) FROM business.orders')
            try:
                source_count = query('SELECT COUNT(*) FROM business.orders')
                shadow_count = query('SELECT COUNT(*) FROM sql_path_fixture.orders')
                assert source_count != shadow_count, (source_count, shadow_count)
                assert query('EXECUTE path_count') == source_count
                for path, expected in (
                    ('sql_path_fixture,business', shadow_count),
                    ('business,sql_path_fixture', source_count),
                ):
                    query(f'SET search_path TO {path}')
                    assert query('SELECT COUNT(*) FROM orders') == expected, path
                    assert query('SELECT COUNT(*) FROM business.orders') == source_count, path
                    assert query('SELECT COUNT(*) FROM sql_path_fixture.orders') == shadow_count, path
                    assert query('EXECUTE path_count') == expected, path
                    assert query('EXECUTE path_qualified_count') == source_count, path
                query("SET search_path TO ''")
                tags = []
                rows, errors, description, _ = client.query("EXECUTE path_count", command_tags=tags)
                assert [error["C"] for error in errors] == ["42P01"], errors
                assert rows == [] and description is None and tags == [], (rows, description, tags)
                assert query("EXECUTE path_qualified_count") == source_count
                query("SET search_path TO business,sql_path_fixture")
                assert query("EXECUTE path_count") == source_count
                session_path = query('SHOW search_path')
                for finish in ('COMMIT', 'ROLLBACK'):
                    query('BEGIN READ ONLY')
                    query('SET LOCAL search_path TO sql_path_fixture,business')
                    assert query('SELECT COUNT(*) FROM orders') == shadow_count, finish
                    assert query('EXECUTE path_count') == shadow_count, finish
                    assert query('EXECUTE path_qualified_count') == source_count, finish
                    query(finish)
                    assert query('SHOW search_path') == session_path, finish
                    assert query('EXECUTE path_count') == source_count, finish
            finally:
                query('DEALLOCATE path_count')
                query('DEALLOCATE path_qualified_count')
                query("SELECT pg_catalog.set_config('search_path'," + literal(original_search_path) + ",false)")
                query('DROP FOREIGN TABLE sql_path_fixture.orders')
                query('DROP SCHEMA sql_path_fixture')
            assert query('SHOW search_path') == [[original_search_path]]
            assert query('SELECT 2-user_id AS user_id FROM business.orders '
                         'WHERE user_id=0 ORDER BY user_id') == [['2']]
            assert query('SELECT 2-user_id AS user_id,COUNT(*) FROM business.orders '
                         'WHERE user_id<2 GROUP BY user_id HAVING user_id=0 ORDER BY user_id') == [['2', '1']]
            # Parser/binder guards belong to the real frontend, not the network executor fixture.
            for sql,state in [
                ('SELECT missing FROM business.orders','42703'),
                ('SELECT * FROM business.unregistered_relation','42P01'),
                ('SELECT pg_catalog.lemo_missing_function(user_id) FROM business.orders','42883'),
                ('SELECT user_id FROM business.orders WHERE amount','42804'),
                ('SELECT GROUPING(amount) FROM business.orders GROUP BY ROLLUP(user_id)','42803'),
                ('SELECT GROUPING(user_id+1) FROM business.orders GROUP BY ROLLUP(user_id)','42803'),
                ('SELECT SUM(COUNT(*)) FROM business.orders','42803'),
                ('SELECT COUNT(*) FROM business.orders GROUP BY SUM(amount)','42803'),
                ('SELECT amount FROM business.orders GROUP BY amount HAVING user_id>0','42803'),
                ('SELECT (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601'),
                ('SELECT 1 IN (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601'),
                ('SELECT 1 = ANY (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601'),
                ('SELECT 1 = ALL (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601'),
                ('SELECT 1 NOT IN (SELECT user_id,amount FROM business.orders WHERE user_id=1)', '42601'),
                ('SELECT 1 = SOME (SELECT user_id,amount FROM business.orders WHERE user_id=1)', '42601'),
                ('SELECT ROW(1::BIGINT,1::BIGINT) < '
                 '(SELECT user_id,amount FROM business.orders WHERE user_id=1)', '0A000'),
                ('SELECT ROW(1::BIGINT,1::BIGINT) >= '
                 '(SELECT user_id,amount FROM business.orders WHERE user_id<0)', '0A000'),
                ('SELECT amount,SUM(amount) FROM business.orders','42803'),
                ('SELECT amount FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id','42702'),
                ('SELECT user_id FROM business.orders GROUP BY amount','42803'),
                ('SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id HAVING COUNT(*)>0','42803'),
                ('SELECT DISTINCT user_id FROM business.orders ORDER BY amount','42P10'),
                ('SELECT DISTINCT user_id FROM business.orders ORDER BY user_id+1','42P10'),
                ('SELECT DISTINCT ON (user_id) user_id,amount FROM business.orders ORDER BY amount,user_id','42P10'),
                ('SELECT user_id FROM business.orders FETCH FIRST ROW WITH TIES','42601'),
                ('SELECT user_id FROM business.orders OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES','42601'),
                ('SELECT user_id FROM business.orders ORDER BY 2','42P10'),
                ('SELECT user_id FROM business.orders GROUP BY 2','42P10'),
                ('SELECT user_id AS result_key FROM business.orders WHERE result_key=1','42703'),
                ('SELECT v.k FROM (SELECT user_id,amount FROM business.orders) AS v(k,k)','42702'),
                ('SELECT 1 FROM business.orders AS o, business.orders AS o','42712'),
                ('SELECT v.user_id FROM (SELECT user_id FROM business.orders) AS v(k)','42703'),
                ('SELECT merged.amount FROM business.orders a '
                 'JOIN business.orders b USING (user_id) AS merged','42703'),
                ('SELECT orders.user_id FROM business.orders AS o','42P01'),
                ('SELECT user_id,COUNT(*) AS result_count FROM business.orders GROUP BY user_id '
                 'HAVING result_count>0','42703'),
                ('SELECT user_id AS result_key,amount AS result_key FROM business.orders '
                 'ORDER BY result_key','42702'),
                ('SELECT user_id FROM business.orders UNION SELECT user_id,amount FROM business.orders','42601'),
                ('WITH x AS (SELECT 1), x AS (SELECT 2) SELECT * FROM x','42712'),
                ('WITH OrdersKey AS (SELECT 1), orderskey AS (SELECT 2) SELECT * FROM OrdersKey', '42712'),
                ('WITH earlier AS (SELECT key FROM later), '
                 'later(key) AS (SELECT user_id FROM business.orders) SELECT key FROM earlier','42P01'),
                ('WITH renamed(key,extra) AS (SELECT user_id FROM business.orders) '
                 'SELECT key FROM renamed','42P10'),
                ('WITH renamed(key) AS (SELECT user_id FROM business.orders) '
                 'SELECT user_id FROM renamed','42703'),
                ('SELECT (','42601')]:
                rows, errors, _, _ = client.query(sql)
                assert not rows and errors and errors[0]['C'] == state, (sql, rows, errors)
                assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
            for predicate in (
                "label ILIKE '%你%'",
                "label NOT ILIKE '%你%'",
                "label ILIKE '你!_%' ESCAPE '!'",
                "label SIMILAR TO '%你%'",
                "label NOT SIMILAR TO '%你%'",
                "label ~ '你'",
                "label ~* '你'",
                "label !~ '你'",
                "label !~* '你'",
            ):
                sql = f"SELECT {predicate} FROM business.items WHERE id=1"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
                assert not rows and description is None and tags == [], (sql, rows, description, tags)
            assert query("SELECT label LIKE '%你%' FROM business.items WHERE id=1") == [["t"]]
            catalog_sql = "SELECT COUNT(*) FROM pg_catalog.pg_class WHERE relname='forbidden_network'"
            assert query(catalog_sql) == [["0"]]
            for sql in (
                "SELECT user_id INTO public.forbidden_network FROM business.orders",
                "SELECT user_id INTO TEMP TABLE forbidden_network FROM business.orders",
                "CREATE TABLE public.forbidden_network AS SELECT user_id FROM business.orders",
                "CREATE TABLE public.forbidden_network AS SELECT user_id FROM business.orders WITH NO DATA",
                "CREATE TEMP TABLE forbidden_network AS SELECT user_id FROM business.orders",
            ):
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
                assert not rows and description is None and tags == [], (sql, rows, description, tags)
                assert query(catalog_sql) == [["0"]], sql
            for locking in (
                "FOR UPDATE",
                "FOR NO KEY UPDATE",
                "FOR SHARE",
                "FOR KEY SHARE",
                "FOR UPDATE OF o NOWAIT",
                "FOR UPDATE OF o SKIP LOCKED",
            ):
                sql = f"SELECT o.user_id FROM business.orders AS o WHERE o.user_id=1 {locking}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
                assert not rows and description is None and tags == [], (sql, rows, description, tags)
            assert query("SELECT user_id FROM business.orders WHERE user_id=1") == [["1"]]
            print('PASS resident parser/binder guards and error recovery',flush=True)
            return
        if args.case=='optimizer-audit':
            from optimizer_calibration import calibrate
            cases=[
                ('uniform-equality','SELECT user_id FROM business.orders WHERE user_id=CAST(17 AS BIGINT)'),
                ('integer-range','SELECT user_id FROM business.orders WHERE amount>=CAST(10 AS BIGINT) AND amount<=CAST(29 AS BIGINT)'),
                ('hot-key','SELECT id FROM business.audit_values WHERE k=CAST(0 AS BIGINT)'),
                ('rare-key','SELECT id FROM business.audit_values WHERE k=CAST(7 AS BIGINT)'),
                ('correlated-and','SELECT id FROM business.audit_values WHERE k=CAST(1 AS BIGINT) AND g=CAST(1 AS BIGINT)'),
                ('contradictory-correlated','SELECT id FROM business.audit_values WHERE k=CAST(1 AS BIGINT) AND g=CAST(2 AS BIGINT)'),
                ('outside-range','SELECT id FROM business.audit_values WHERE k>CAST(100 AS BIGINT)'),
                ('null-count','SELECT id FROM business.audit_values WHERE nullable IS NULL'),
                ('unsupported-like',"SELECT id FROM business.audit_values WHERE label LIKE '%x%'"),
                ('single-group','SELECT k FROM business.audit_values GROUP BY k'),
                ('limit-offset','SELECT id FROM business.audit_values LIMIT 7 OFFSET 3'),
                ('uniform-join','SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.id=b.id'),
                ('disjoint-outer','SELECT a.id,b.id FROM business.items a LEFT JOIN business.items b ON a.id=b.id+100'),
            ]
            tables=[('orders',file),('items',typed),('audit_values',optimizer_tables[0][1])]
            report=calibrate(binary,root,cases,tables,query,db,run,literal)
            print('PASS optimizer audit',len(report['measurements']),'measurements;',report['summary'],root)
            return
        if args.case in (None,'statistics-contract'):
            for name,path in statistics_tables:
                sql='SELECT k FROM business.'+name+' WHERE k IS NULL'
                bound=root/(name+'.bound');bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                command=['--native-query',bound,'--shared-table',name+'='+str(path)]
                text=explain_native(command);(root/(name+'-explain.txt')).write_text(text)
                assert 'native_fragment' in text and ' local_plan' not in text and str(path) in text,text
                # Collection provenance is covered by scan_test; native Explain
                # exposes execution stages, without retired width estimates.
                import pyarrow.parquet as pq
                footer=pq.read_metadata(path);assert footer.num_rows==4 and footer.num_row_groups==2,footer
                if name=='footer_complete':
                    columns=[footer.row_group(i).column(0).statistics for i in range(2)]
                    assert all(columns) and sum(column.null_count for column in columns)==1 and min(column.min for column in columns)==1 and max(column.max for column in columns)==4,columns
                else:
                    assert all(footer.row_group(i).column(0).statistics is None for i in range(2)),footer
                assert query(sql)==[[None]]
                sql='SELECT k FROM business.'+name+' WHERE k>CAST(100 AS BIGINT)'
                bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                text=explain_native(command)
                assert 'native_fragment' in text and ' local_plan' not in text,text
                assert query(sql)==[]
            # Removed options are rejected even when set to off; no hidden compatibility entry remains.
            for mode in ('on','off'):
                for arguments in ([binary,'master','127.0.0.1:0',root/('removed-coordinator-'+mode)],):
                    result=subprocess.run(list(map(str,arguments))+['--analyze-statistics',mode],
                                          capture_output=True,text=True,timeout=30)
                    assert result.returncode and 'unknown' in result.stderr,result
            print('PASS statistics contract: footer-only complete/missing, missing stays unknown, removed flags rejected and native rows',root)
            if args.case=='statistics-contract':return
        if args.case in (None,'optimizer'):
            cases=[("SELECT m.id,i.amount FROM business.money m JOIN business.items i ON m.id=i.id",'build=0'),
                   ("SELECT m.id,i.amount FROM business.items i JOIN business.money m ON m.id=i.id",'build=1')]
            for index,(sql,build) in enumerate(cases):
                saved=root/('cbo-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                command=['--native-query',saved,'--shared-table','items='+str(typed),'--shared-table','money='+str(money),'--partitions','3']
                normal=explain_native(command);costed=explain_native(command+['--native-optimizer-rule','join-order=off','--native-optimizer-rule','build-side-probe-side=off'])
                # Physical selection/proof belongs to native_physical_optimizations.
                # Explain exposes materialized native stages, not the retired selector trace.
                assert 'native_fragment' in costed and ' local_plan' not in costed,costed
                (root/('cbo-'+str(index)+'.txt')).write_text(costed)
                forced=explain_native(command+['--join-strategy','shuffle'])
                assert 'auto MapJoin build=' not in forced and 'native_fragment' in forced,forced
                assert Counter(map(tuple,query(sql)))==Counter((str(i),str(i*10)) for i in (1,2,3))
            # Native selection uses fixed Parquet stored bytes even for variable-width payloads.
            missing_sql='SELECT m.id,i.label FROM business.money m JOIN business.items i ON m.id=i.id'
            missing_plan=root/'cbo-missing-width.bound'
            missing_plan.write_text(query('SELECT pg_catalog.lemo_compile('+literal(missing_sql)+')')[0][0])
            missing_command=list(command);missing_command[missing_command.index('--native-query')+1]=missing_plan
            missing=explain_native(missing_command)
            (root/'cbo-missing-width.txt').write_text(missing)
            assert 'native_fragment' in missing and ' local_plan' not in missing,missing
            assert Counter(map(tuple,query(missing_sql)))==Counter((str(i),'你好') for i in (1,2,3))
            bad=subprocess.run(list(map(str,[binary,'master','127.0.0.1:0',root/'unknown-aqe','--aqe-rule','unknown=on'])),capture_output=True,text=True,timeout=30)
            assert bad.returncode and 'unknown AQE rule' in bad.stderr,bad
            assert query('SELECT id FROM (SELECT id FROM business.money ORDER BY id) s ORDER BY id')==[['1'],['2'],['3']]
            replay_sql='SELECT o.user_id,m.id FROM business.orders o JOIN business.money m ON o.user_id=m.id'
            replay_plan=root/'aqe-rules.bound';replay_plan.write_text(query('SELECT pg_catalog.lemo_compile('+literal(replay_sql)+')')[0][0])
            for mode in ('off','master-off','coalesce'):
                job=root/('aqe-'+mode)
                arguments=['--native-query',replay_plan,'--shared-table','orders='+str(file),'--shared-table','money='+str(money),'--partitions','3','--join-strategy','shuffle','--aqe-rule','coalesce='+('on' if mode=='coalesce' else 'off')]
                if mode=='master-off':arguments.extend(['--aqe','off','--aqe-rule','coalesce=on'])
                previous_trace=os.environ.get('LEMO_QUERY_TRACE_ENABLED')
                os.environ['LEMO_QUERY_TRACE_ENABLED']='1'
                try:output=execute_native(job,arguments)
                finally:
                    if previous_trace is None:os.environ.pop('LEMO_QUERY_TRACE_ENABLED',None)
                    else:os.environ['LEMO_QUERY_TRACE_ENABLED']=previous_trace
                (root/('aqe-'+mode+'.txt')).write_text(output)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                assert Counter(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall())==Counter((i,i) for i in (1,2,3))
                revision=job/'result-coalescing.plan'
                assert not revision.exists(),(mode,output)
            observer_off=root/'aqe-observer-off';observer_arguments=list(arguments)
            previous=os.environ.get('LEMO_QUERY_TRACE_ENABLED');os.environ['LEMO_QUERY_TRACE_ENABLED']='0'
            try:output=execute_native(observer_off,observer_arguments)
            finally:
                if previous is None:os.environ.pop('LEMO_QUERY_TRACE_ENABLED',None)
                else:os.environ['LEMO_QUERY_TRACE_ENABLED']=previous
            assert not (observer_off/'aqe-diagnostics.json').exists() and not (observer_off/'result-coalescing.plan').exists(),output
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            assert Counter(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall())==Counter((i,i) for i in (1,2,3))


            print('PASS native plans, explicit Shuffle policy, AQE lifecycle and SQL row bags',root)
            if args.case=='optimizer':return
        if args.case in (None,'optimizer-next'):
            query('SET join_collapse_limit=1');query('SET from_collapse_limit=1')
            sql='SELECT COUNT(*),SUM(a.v+b.v+c.v+d.v) FROM business.join_order_1 a JOIN business.join_order_3 c ON a.k=c.k JOIN business.join_order_4 d ON c.k=d.k JOIN business.join_order_2 b ON d.k=b.k'
            bound=root/'join-order.bound';bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            command=['--native-query',bound,'--partitions','3']
            for name,path in optimizer_tables:command.extend(['--shared-table',name+'='+str(path)])
            described=explain_native(command+['--native-optimizer-rule','join-order=on'])
            (root/'join-order-explain.txt').write_text(described)
            assert 'native_fragment' in described,described
            assert ' local_plan' not in described,described
            forced=explain_native(command+['--native-optimizer-rule','join-order=on','--join-strategy','shuffle'])
            assert 'CBO left-deep DP' not in forced,forced
            oracle=sql
            for name,path in optimizer_tables:oracle=oracle.replace('business.'+name,'read_parquet('+literal(path)+')')
            expected=db.execute(oracle).fetchall()
            assert query(sql)==[[None if value is None else str(value) for value in row] for row in expected]
            for enabled in ('off','on'):
                job=root/('join-order-'+enabled)
                output=execute_native(job,command+['--native-optimizer-rule','join-order='+enabled])
                (root/('join-order-'+enabled+'.txt')).write_text(output)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                assert db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()==expected,(enabled,output)
                assert not (job/'execution.context').exists()
                assert not any(p.suffix in ('.reservation','.remote','.selected') for p in (job/'tasks').glob('*'))
                if enabled=='on':
                    assert not (job/'execution.plan').exists() and not (job/'plan.txt').exists()
                    query_id='unsupported-retired-resume'
                    replay=subprocess.run(list(map(str,[binary,'resume-query',job,query_id,endpoint])),capture_output=True,text=True,timeout=30)
                    (root/'join-order-resume.txt').write_text(replay.stdout+replay.stderr)
                    assert replay.returncode==2 and 'Usage:' in replay.stderr and 'resume-query' not in replay.stderr,replay
                    assert not (job/'execution.plan').exists() and not (job/'plan.txt').exists(),'unsupported resume created a plan file'


            # Compare the same logical SQL through the normal PG and master paths.
            # DuckDB independently evaluates the source Parquet bags.
            for name, small_sql in (
                ('non-equi-join-cost',
                 'SELECT f.a,count(*) FROM business.cost_fact f JOIN business.cost_dim a ON f.a=a.k '
                 'JOIN business.cost_dim b ON f.b=b.k AND a.s<>b.s GROUP BY f.a'),
                ('non-equi-join-equality-candidate',
                 'SELECT f.a,count(*) FROM business.cost_wide_dim a, business.cost_wide_dim b, business.cost_fact f '
                 'WHERE f.a=a.k AND f.b=b.k AND a.s<>b.s GROUP BY f.a'),
                ('exported-group-state',
                 'SELECT d.g1,d.g2,d.g3,d.g4,sum(f.v),count(*) FROM business.state_fact f '
                 'JOIN business.state_dim d ON f.k=d.k GROUP BY d.g1,d.g2,d.g3,d.g4'),
            ):
                oracle_sql = small_sql
                for table, path in optimizer_tables:
                    oracle_sql = oracle_sql.replace('business.' + table, 'read_parquet(' + literal(path) + ')')
                expected = Counter(tuple(None if value is None else str(value) for value in row)
                                   for row in db.execute(oracle_sql).fetchall())
                plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + small_sql))
                (root / (name + '-explain.txt')).write_text(plan)
                if name.startswith('non-equi-join-'):
                    topology, marker, details = plan.partition('\ntask_details ')
                    assert marker and ' omitted 0' in details.splitlines()[-1], plan
                    sources = {}
                    for task in details.split('\ntask_detail stage_id ')[1:]:
                        stage = int(task.split()[0])
                        for line in task.splitlines():
                            if line.startswith('source '):
                                sources.setdefault(stage, set()).add(Path(shlex.split(line)[1]).name)
                    stages = explain_stage_sections(topology)
                    if name == 'non-equi-join-cost':
                        assert 'scope=12' not in plan and ' scope 12' not in plan, plan
                        hash_exchanges = {
                            int(line.split()[1]) for line in topology.splitlines()
                            if line.startswith('exchange ') and ' kind 0 ' in line
                        }
                        leaf_pairs = []
                        for stage in stages:
                            ports = list(input_summaries(stage))
                            if len(ports) == 2 and all(
                                    port['kind'] == '2' and int(port['exchange']) in hash_exchanges
                                    for port in ports):
                                producers = {int(port['producer_stage_id']) for port in ports}
                                if len(producers) == 2 and producers <= sources.keys():
                                    leaf_pairs.append(set.union(*(sources[producer] for producer in producers)))
                        assert leaf_pairs == [{'cost_fact.parquet', 'cost_dim.parquet'}], plan
                    else:
                        # With CBO disabled, the first connected pair in SQL order
                        # is the non-equi dimension pair. Both later equi keys survive.
                        nested = [stage for stage in stages if 'scope=12' in stage or ' scope 12' in stage]
                        assert len(nested) == 1, plan
                        nested_stage = int(nested[0].split()[0])
                        dim_inputs = list(input_summaries(nested[0]))
                        assert len(dim_inputs) == 2 and all(port['kind'] == '9' for port in dim_inputs), plan
                        dim_producers = {int(port['producer_stage_id']) for port in dim_inputs}
                        assert len(dim_producers) == 2 and all(
                            sources.get(producer) == {'cost_wide_dim.parquet'} for producer in dim_producers), plan
                        fact_stages = {stage for stage, paths in sources.items() if paths == {'cost_fact.parquet'}}
                        assert len(fact_stages) == 1, plan
                        expected_producers = {nested_stage, *fact_stages}
                        keyed_outputs = {(int(section.split()[0]), int(exchange))
                                         for section in stages for exchange in re.findall(
                                             r'(?m)^exchange (\d+) output_port \d+ kind 0 buckets \d+ key_field \d+ keys \d+,\d+$',section)}
                        assert any(
                            len(ports) == 2 and {int(port['producer_stage_id']) for port in ports} == expected_producers and
                            all(port['kind'] == '2' and (int(port['producer_stage_id']),int(port['exchange'])) in keyed_outputs
                                for port in ports)
                            for ports in (list(input_summaries(stage)) for stage in stages)), plan
                else:
                    bound = root / (name + '.bound')
                    bound.write_text(query('SELECT pg_catalog.lemo_compile(' + literal(small_sql) + ')')[0][0])
                    shuffle_rows = {}
                    for state in ('on', 'off'):
                        options = ['--native-query', bound, '--partitions', '2', '--aqe', 'off', '--state-aggregates', state]
                        job = root / (name + '-' + state)
                        output = execute_native(job, options)
                        observed = observed_native_plan(options, output)
                        (job / 'observed-plan.txt').write_text(observed)
                        final = int(re.search(r'(?m)^result_stage (\d+)$', observed)[1])
                        sections = {int(stage.split()[0]):stage for stage in explain_stage_sections(observed)}
                        reads = list(input_summaries(sections[final]))
                        assert len(reads) == 1 and reads[0]['kind'] == '2', observed
                        producer = int(reads[0]['producer_stage_id'])
                        exchange = int(reads[0]['exchange'])
                        assert re.search(rf'(?m)^exchange {exchange} output_port 0 kind 0 buckets 2 key_field \d+ keys \d+,\d+,\d+,\d+$',
                                         sections[producer]), observed
                        stats = (job / 'stage-statistics.txt').read_text().splitlines()
                        stage_start = next(i for i,line in enumerate(stats) if line.startswith(f'stage {producer} '))
                        stage_end = stats.index('end_stage', stage_start)
                        shuffle_rows[state] = sum(int(line.split()[3]) for line in stats[stage_start:stage_end]
                                                  if line.startswith('partition '))
                        result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                        replayed = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
                        assert Counter(tuple(None if value is None else str(value) for value in row) for row in replayed) == expected, state
                    assert 0 < shuffle_rows['on'] < shuffle_rows['off'], shuffle_rows
                    (root / (name + '-shuffle-rows.json')).write_text(json.dumps(shuffle_rows) + '\n')
                assert expected and Counter(map(tuple, query(small_sql))) == expected, name

            comparisons=[
                ("SELECT id FROM business.items WHERE id>=3 AND id<=7",'range'),
                ("SELECT id FROM business.items WHERE id>100",'empty'),
                ("SELECT id FROM business.items WHERE day>=DATE '2026-10-23' AND day<DATE '2026-10-24'",'date'),
                ("SELECT a.id,b.id FROM business.money a LEFT JOIN business.money b ON a.id=b.id+100",'outer'),
                ("SELECT a.id,b.id FROM business.money a FULL JOIN business.money b ON a.id=b.id+100",'full'),
                ("SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.label IS NOT DISTINCT FROM b.label WHERE a.id<3",'null-safe')]
            for sql,name in comparisons:
                expected_sql=sql.replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','read_parquet('+literal(money)+')')
                expected_rows=[[None if v is None else str(v) for v in row] for row in db.execute(expected_sql).fetchall()]
                assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected_rows)),(name,sql)
            query('RESET join_collapse_limit');query('RESET from_collapse_limit')
            print('PASS optimizer-next NULL/range/outer and CBO DP on/off/override with native bags',root)
            if args.case=='optimizer-next':return
        if args.case=='physical-properties':
            assert query('SELECT s.id FROM (SELECT id FROM business.money ORDER BY id DESC) s ORDER BY s.id DESC')==[['3'],['2'],['1']]
            assert query('SELECT s.id FROM (SELECT id FROM business.money ORDER BY id DESC) s LIMIT 1')==[['3']]
            assert query('SELECT s.id FROM (SELECT id FROM business.money ORDER BY id DESC LIMIT 2 OFFSET 1) s ORDER BY s.id')==[['1'],['2']]
            assert query('SELECT s.id FROM (SELECT id,COUNT(*) n FROM business.money GROUP BY id) s ORDER BY s.id LIMIT 2')==[['1'],['2']]
            value=query('SELECT (SELECT AVG(id) FROM business.money) FROM business.money m WHERE m.id=1')
            assert Decimal(value[0][0])==Decimal(2),value
            _,errors,_,_=client.query('SELECT (SELECT id FROM business.money) FROM business.money m WHERE m.id=1')
            assert errors,'scalar cardinality error suppressed'
            print('PASS focused Dataset properties: explicit nested order, LIMIT/OFFSET, grouped output, AVG and scalar cardinality',root)
            return
        # The full resident entry owns these shared checks; focused cases run their own assertions.
        if args.case is None:
            # Original precision/scale survives source binding, native execution and
            # PG conversion, including 128-bit limits, tiny fractions and NULL.
            expected_money=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row]
                            for row in db.execute('SELECT * FROM money').fetchall()]
            actual_money=query('SELECT id,price,wide,fraction FROM business.money')
            assert Counter(map(tuple,actual_money))==Counter(map(tuple,expected_money)),(actual_money,expected_money)
            assert query('SELECT s.id,s.price,s.wide,s.fraction FROM (SELECT id,price,wide,fraction FROM business.money ORDER BY id LIMIT 3) s ORDER BY s.id')==sorted(expected_money,key=lambda row:int(row[0]))
            assert query('SELECT id FROM business.money WHERE price IS NULL')==[['3']]
            assert query('SELECT SUM(price),MIN(price),MAX(price),COUNT(price) FROM business.money')==[['12.33','-0.01','12.34','2']]
            assert query('SELECT SUM(price),MIN(price),MAX(price),COUNT(price) FROM business.money WHERE id>10')==[[None,None,None,'0']]
            assert query('SELECT price+1 AS value FROM business.money ORDER BY id')==[['13.34'],['0.99'],[None]]
            _,overflow_errors,_,_=client.query('SELECT SUM(wide) FROM business.money_overflow')
            assert overflow_errors, 'DECIMAL SUM overflow silently published a value'
            for typ in ('numeric(19,2)','numeric(18,3)','numeric'):
                query('ALTER FOREIGN TABLE business.money ALTER COLUMN price TYPE '+typ)
                failed('SELECT id FROM business.money','0A000')
            query('ALTER FOREIGN TABLE business.money ALTER COLUMN price TYPE numeric(18,2)')
            assert Counter(map(tuple,query('SELECT id,price,wide,fraction FROM business.money')))==Counter(map(tuple,expected_money))
        # The unchanged pinned Q96 must also work with actual matching rows,
        # duplicates and NULL join keys, on two independently owned Workers.
        peer_endpoint=start([binary,'worker',endpoint,'127.0.0.1:0',root/'worker-peer'],'worker-peer')
        peer_process=children[-1]
        # Listening precedes the asynchronous registration handshake. Even a
        # short focused case must start with both Workers actually schedulable.
        peer_deadline=time.monotonic()+15
        while True:
            members=run([binary,'cluster-members',endpoint])
            if any(fields[3]==peer_endpoint and fields[4]=='alive'
                   for fields in map(shlex.split,members.splitlines()[1:])):break
            assert peer_process.poll() is None,(root/'worker-peer.log').read_text()
            assert time.monotonic()<peer_deadline,('peer Worker registration deadline',members)
            time.sleep(.03)
        query('SET search_path=business,pg_catalog,public; SET lemo.query_partitions=3')
        if args.case is None:
            q96=q96_path.read_text()
            expected_q96=[[str(v) for v in row] for row in db.execute(q96).fetchall()]
            assert expected_q96==[['2']] and query(q96)==expected_q96
            (root/'q96.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(q96)+')')[0][0])
            q19_path=ROOT/'scripts/tpcds/queries/q19.sql'
            assert hashlib.sha256(q19_path.read_bytes()).hexdigest()==pin['query_sha256']['q19.sql']
            q19=q19_path.read_text()
            expected_q19=[[None if v is None else str(v) for v in row] for row in db.execute(q19).fetchall()]
            assert expected_q19==[['42','brand','43','maker','49.36']],expected_q19
            assert query(q19)==expected_q19
            (root/'q19.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(q19)+')')[0][0])
            (root/'q19-acceptance.json').write_text(json.dumps({'sql_sha256':pin['query_sha256']['q19.sql'],'expected':expected_q19,'original_source_types':True,'partitions':3,'workers':[worker_endpoint,peer_endpoint]},indent=2)+'\n')
        db.execute('CREATE VIEW orders AS SELECT * FROM read_parquet('+literal(file)+')')
        if args.case=='uint64-boundary':
            def shuffle_input_count():
                return sum('"event":"shuffle_input_link"' in line or '"event":"shuffle_block_link"' in line
                           for log in (root/'worker.log', root/'worker-peer.log')
                           for line in log.read_text().splitlines())

            boundary = [str(2**63-1), str(2**63), str(2**64-1)]
            before = shuffle_input_count()
            boundary_rows, boundary_errors, boundary_desc, _ = client.query(
                'SELECT x, count(*) FROM business.uint64_boundary GROUP BY x ORDER BY x'
            )
            assert not boundary_errors and boundary_rows == [[value, '3'] for value in boundary], (
                boundary_rows, boundary_errors)
            assert boundary_desc is not None
            at = boundary_desc.index(b'\0', 2) + 1
            assert struct.unpack_from('!I', boundary_desc, at + 6)[0] == 1700
            assert struct.unpack_from('!i', boundary_desc, at + 12)[0] == (20 << 16) + 4
            shuffle_links = shuffle_input_count() - before
            assert shuffle_links > 0, 'no executed Worker Shuffle input observed'
            assert query('SELECT x FROM business.uint64_boundary ORDER BY x DESC') == [
                [value] for value in reversed(boundary) for _ in uint64_parts]

            # Inject a changed file behind an already bound BIGINT source to
            # exercise Worker rejection through PG, rather than startup discovery.
            replacement = root/'uint64-replacement.parquet'
            shutil.copyfile(integer_fixtures/'uint64_modern_only.parquet', replacement)
            replacement.replace(unsigned_rejection_path)
            rejected_rows, rejected_errors, _, _ = client.query('SELECT x FROM business.uint64_rejection')
            assert not rejected_rows and rejected_errors and 'native file physical schema mismatch' in (
                rejected_errors[0]['M']), (rejected_rows, rejected_errors)
            (root/'uint64-boundary-acceptance.json').write_text(json.dumps({
                'grouped_rows': boundary_rows, 'pg_oid': 1700, 'pg_typmod': (20 << 16) + 4,
                'shuffle_input_events': shuffle_links, 'descending_order_checked': True,
                'worker_rejection': rejected_errors[0]['M'],
            }, indent=2)+'\n')
            print('PASS UINT64 signed boundary, executed Shuffle, PG numeric and signed schema mismatch rejection', flush=True)
            return
        if args.case=='integer-types':
            rows, errors, desc, _ = client.query(
                'SELECT value FROM business.ubigint_values WHERE value=18446744073709551615'
            )
            assert not errors and rows and all(row == ['18446744073709551615'] for row in rows), (rows, errors)
            at = desc.index(b'\0', 2) + 1
            assert struct.unpack_from('!I', desc, at + 6)[0] == 1700
            assert struct.unpack_from('!i', desc, at + 12)[0] == (20 << 16) + 4
            print('PASS UBIGINT maximum with PG NUMERIC(20,0) output', flush=True)
            evidence=[];parameter_cases=0
            def numeric_binary(value):
                if value==0:return struct.pack('!hhhh',0,0,0,0)
                text=str(value);text='0'*((-len(text))%4)+text
                digits=[int(text[i:i+4]) for i in range(0,len(text),4)]
                return struct.pack('!hhhh',len(digits),len(digits)-1,0,0)+b''.join(struct.pack('!h',d) for d in digits)
            def decode_integer(raw,oid):
                if oid!=1700:return int.from_bytes(raw,'big',signed=True)
                count,weight,sign,scale=struct.unpack_from('!hhhh',raw)
                assert sign==0 and scale==0,(sign,scale)
                return sum(struct.unpack_from('!h',raw,8+2*i)[0]*10000**(weight-i) for i in range(count))
            for typ,(pg_type,oid,low,high) in integer_types.items():
                name=typ+'_values';relation='business.'+name
                compare = (
                    f'SELECT value={high} AS eq,value<>{high} AS ne,'
                    f'value<{high} AS lt,value<={high} AS le,value>{high} AS gt,value>={high} AS ge,'
                    f'value IS DISTINCT FROM {high} AS distinct_high,'
                    f'value IS NOT DISTINCT FROM {high} AS same_high FROM {relation} ORDER BY id'
                )
                below = ['f', 't', 't', 't', 'f', 'f', 't', 'f']
                equal = ['t', 'f', 'f', 't', 'f', 't', 'f', 't']
                null = [None, None, None, None, None, None, 't', 'f']
                actual = query(compare)
                assert actual == [below, equal, below, below, below, below, null, below], (compare, actual)
                evidence.append({'sql': compare, 'rows': len(actual)})
                frame = 'ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'
                windows = (
                    'SELECT LAG(value) OVER (ORDER BY id) AS lag_one, LEAD(value) OVER (ORDER BY id) AS lead_one,'
                    ' LAG(value,2) OVER (ORDER BY id) AS lag_two, LEAD(value,2) OVER (ORDER BY id) AS lead_two,'
                    f" LAG(value,2,CAST('{high}' AS {pg_type})) OVER (ORDER BY id) AS lag_default,"
                    f" LEAD(value,2,CAST('{low}' AS {pg_type})) OVER (ORDER BY id) AS lead_default,"
                    f' FIRST_VALUE(value) OVER ({frame}), LAST_VALUE(value) OVER ({frame}),'
                    f' NTH_VALUE(value,2) OVER ({frame}) FROM {relation} WHERE id IN (0,1,6) ORDER BY id'
                )
                actual, errors, description, _ = client.query(windows)
                lo, hi = str(low), str(high)
                expected = [[None, hi, None, None, hi, None, lo, None, hi],
                            [lo, None, None, None, hi, lo, lo, None, hi],
                            [hi, None, lo, None, lo, lo, lo, None, hi]]
                assert not errors and actual == expected, (windows, actual, errors)
                offset = 2
                window_oids = []
                for _ in range(struct.unpack_from('!H', description)[0]):
                    end = description.index(b'\0', offset)
                    window_oids.append(struct.unpack_from('!I', description, end + 7)[0])
                    offset = end + 19
                assert window_oids == [oid] * 9, (typ, window_oids, oid)
                evidence.append({'sql': windows, 'rows': len(actual), 'oids': window_oids})
                queries=[
                    'SELECT id,value FROM '+relation+' ORDER BY value NULLS FIRST,id',
                    'SELECT id,value FROM '+relation+' ORDER BY value DESC NULLS LAST,id',
                    'SELECT value,COUNT(*) FROM '+relation+' GROUP BY value ORDER BY value NULLS FIRST',
                    'SELECT a.id,b.id FROM '+relation+' a JOIN '+relation+' b ON a.value=b.value ORDER BY a.id,b.id',
                    'SELECT MIN(value),MAX(value),SUM(value),COUNT(value),COUNT(DISTINCT value) FROM '+relation,
                    'SELECT DISTINCT value FROM '+relation+' ORDER BY value NULLS LAST',
                    'SELECT value FROM '+relation+' UNION SELECT value FROM '+relation+' ORDER BY value NULLS FIRST',
                    'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) FROM '+relation+' ORDER BY id',
                    'SELECT id,CASE WHEN id<3 THEN value ELSE NULL END,COALESCE(value,0) FROM '+relation+' ORDER BY id',
                    'SELECT id FROM '+relation+' WHERE value='+str(high)+' ORDER BY id',
                    'SELECT id,value FROM '+relation+' WHERE id<0',
                    'SELECT id,SIGN(value) AS direction FROM '+relation+' ORDER BY id',
                ]
                for index,sql in enumerate(queries):
                    oracle=sql.replace(relation,name);width=len(db.execute(oracle).description)
                    expected=[list(row) for row in db.execute('SELECT '+','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(width))+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(width))+')').fetchall()]
                    if index == 4:
                        (root/(typ+'-aggregate.bound')).write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    actual=query(sql);assert actual==expected,(sql,actual,expected)
                    record={'sql':sql,'rows':len(actual)}
                    if index == 11:
                        _,errors,description,_=client.query(sql+' LIMIT 1')
                        assert not errors,errors
                        offset=2;sign_types=[]
                        for _ in range(struct.unpack_from('!H',description)[0]):
                            offset=description.index(b'\0',offset)+1
                            sign_types.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
                        assert sign_types[-1]==21,sign_types
                    if index in (0,2,3):
                        saved=root/(typ+'-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                        envelope = shlex.split(saved.read_text())
                        assert len(envelope) == 2 and envelope[0] == 'LEMO_NATIVE_QUERY', envelope
                        composition = envelope[1]
                        assert composition.splitlines()[0] == 'LEMO_NATIVE_COMPOSITION', composition
                        source_kind={'tinyint':14,'utinyint':15,'usmallint':16,'uinteger':17,'ubigint':18}[typ]
                        assert 'field 2 "value" '+str(source_kind)+' ' in composition,composition
                        options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                                   '--shared-table', name+'='+str(integer_files[name])]
                        physical = inspected_native_plan(saved, options)
                        saved.with_suffix('.txt').write_text(physical);record['plan']=str(saved.with_suffix('.txt'))
                        # Native Gather is valid for these tiny sources; full row/type/binary checks remain.
                        assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                    evidence.append(record)
                statement=(typ+'_echo').encode();sql=('SELECT $1::'+pg_type+' AS value FROM '+relation+' WHERE id=0').encode()
                client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,oid))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
                at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid,desc
                if oid==1700:assert struct.unpack_from('!i',desc,at+12)[0]==(20<<16)+4,desc
                for index,value in enumerate([None,low,high]):
                    for binary_input in (False,True):
                        raw=None if value is None else str(value).encode() if not binary_input else numeric_binary(value) if oid==1700 else value.to_bytes({21:2,23:4,20:8}[oid],'big',signed=True)
                        portal=(typ+'_'+str(index)+'_'+str(int(binary_input))).encode()
                        bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                        client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                        observed=[];errors=[];desc=None
                        while True:
                            kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                            if kind==b'E':errors.append(data)
                            if kind==b'T':desc=data
                            if kind==b'D':
                                length=struct.unpack_from('!i',data,2)[0];observed.append(None if length<0 else decode_integer(data[6:6+length],oid))
                            if kind==b'Z':break
                        assert not errors and observed==[value],(typ,value,observed,errors)
                        at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid and struct.unpack_from('!H',desc,at+16)[0]==1,desc
                        parameter_cases+=1
                query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE TEXT')
                failed('SELECT value FROM '+relation,'0A000')
                query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE '+pg_type)
                assert len(query('SELECT value FROM '+relation))==8
            # The source stays unsigned; PG's visible NUMERIC domain is explicit and exact.
            query('ALTER FOREIGN TABLE business.ubigint_values ALTER COLUMN value TYPE numeric(19,0)')
            failed('SELECT value FROM business.ubigint_values','0A000')
            query('ALTER FOREIGN TABLE business.ubigint_values ALTER COLUMN value TYPE numeric(20,0)')
            assert query('SELECT MAX(value) FROM business.ubigint_values')==[['18446744073709551615']]
            (root/'integer-types-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_cases':parameter_cases,'mapping':integer_types,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('integer types acceptance passed',flush=True);return
        if args.case=='temporal':
            query("SET DateStyle='ISO, YMD'; SET TimeZone='UTC'");db.execute("SET TimeZone='UTC'")
            evidence=[];parameter_count=0
            for typ,oid in [('time',1083),('timestamptz',1184)]:
                name=typ+'_values';relation='business.'+name
                queries=[
                    'SELECT id,value FROM '+relation+' ORDER BY value NULLS FIRST,id',
                    'SELECT id,value FROM '+relation+' ORDER BY value DESC NULLS LAST,id',
                    'SELECT value,COUNT(*) FROM '+relation+' GROUP BY value ORDER BY value NULLS FIRST',
                    'SELECT a.id,b.id FROM '+relation+' a JOIN '+relation+' b ON a.value=b.value ORDER BY a.id,b.id',
                    'SELECT MIN(value),MAX(value),COUNT(value),COUNT(DISTINCT value) FROM '+relation,
                    'SELECT DISTINCT value FROM '+relation+' ORDER BY value NULLS LAST',
                    'SELECT value FROM '+relation+' UNION SELECT value FROM '+relation+' ORDER BY value NULLS FIRST',
                    'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) FROM '+relation+' ORDER BY id',
                    'SELECT id,CASE WHEN id<3 THEN value ELSE NULL::'+typ+' END FROM '+relation+' ORDER BY id',
                    'SELECT id,value FROM '+relation+' WHERE id<3 ORDER BY value,id',
                ]
                if typ == 'time':
                    queries.append(
                        'SELECT EXTRACT(SECOND FROM value) FROM business.time_values '
                        'WHERE id IN (1,2,4,5) ORDER BY id'
                    )
                for index,sql in enumerate(queries):
                    oracle=sql.replace(relation,name);width=len(db.execute(oracle).description)
                    rows=db.execute('SELECT '+','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(width))+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(width))+')').fetchall()
                    expected=[[v.replace(' (BC)','')+' BC' if v is not None and ' (BC)' in v else v for v in row] for row in rows]
                    actual=query(sql);assert actual==expected,(sql,actual,expected)
                    record={'sql':sql,'rows':len(actual)}
                    if index in (0,2,3):
                        saved=root/(typ+'-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                        options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                                   '--shared-table', name+'='+str(temporal_files[name])]
                        physical = inspected_native_plan(saved, options)
                        saved.with_suffix('.txt').write_text(physical);record['plan']=str(saved.with_suffix('.txt'))
                        assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                    evidence.append(record)
                statement=(typ+'_echo').encode();sql=('SELECT $1::'+typ+' AS value FROM '+relation+' WHERE id=0').encode()
                client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,oid))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
                at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid,desc
                values=[(None,None),('00:00:00',0),('00:00:00.000001',1),('23:59:59.999999',86399999999),('24:00:00',86400000000)] if typ=='time' else [(None,None),('2000-01-01 01:00:00+01',0),('1999-12-31 18:59:59.999999-05',-1),('2000-01-01 00:00:00.000001+00',1),('1970-01-01 00:00:00+00',-946684800000000),('infinity',2**63-1),('-infinity',-2**63)]
                for index,(text,micros) in enumerate(values):
                    for binary_input in (False,True):
                        raw=None if text is None else struct.pack('!q',micros) if binary_input else text.encode()
                        portal=(typ+'_'+str(index)+'_'+str(int(binary_input))).encode()
                        bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                        client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                        observed=[];errors=[];desc=None
                        while True:
                            kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                            if kind==b'E':errors.append(data)
                            if kind==b'T':desc=data
                            if kind==b'D':
                                length=struct.unpack_from('!i',data,2)[0];observed.append(None if length<0 else struct.unpack('!q',data[6:6+length])[0])
                            if kind==b'Z':break
                        assert not errors and observed==[micros],(typ,text,observed,errors)
                        at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid and struct.unpack_from('!H',desc,at+16)[0]==1,desc
                        parameter_count+=1
                failed("SELECT ''::"+typ+' FROM '+relation,'22007')
                query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE '+typ+'(3)')
                failed('SELECT value FROM '+relation,'0A000')
                query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE '+typ+'(6)')
                assert len(query('SELECT value FROM '+relation))==len(temporal_values[typ])
            query("SET TimeZone='America/New_York'")
            assert query('SELECT value FROM business.timestamptz_values WHERE id<2 ORDER BY id')==[['1999-12-31 19:00:00.000001-05']]*2
            assert query("SELECT '2000-01-01 01:00:00.000001+01'::timestamptz FROM business.time_values WHERE id=0")==[['1999-12-31 19:00:00.000001-05']]
            query("SET TimeZone='Asia/Shanghai'; SET DateStyle='SQL, DMY'")
            assert query('SELECT value FROM business.timestamptz_values WHERE id=0')==[['01/01/2000 08:00:00.000001 CST']]
            query("SET TimeZone='UTC'; SET DateStyle='ISO, YMD'")
            instant_sql = 'SELECT value FROM business.timestamptz_values WHERE id=0'
            utc_rows = [['2000-01-01 00:00:00.000001+00']]
            assert query(instant_sql) == utc_rows
            query("BEGIN READ ONLY; SET LOCAL TIME ZONE 'America/New_York'")
            assert query(instant_sql) == [['1999-12-31 19:00:00.000001-05']]
            query('COMMIT')
            assert query('SHOW TimeZone') == [['UTC']]
            assert query(instant_sql) == utc_rows
            failed("SELECT '01:00:00+00'::timetz FROM business.time_values",'0A000')
            failed('SELECT EXTRACT(EPOCH FROM value) FROM business.timestamptz_values WHERE id=0', '0A000')
            assert query(instant_sql) == utc_rows
            failed("SELECT INTERVAL '1 microsecond' FROM business.time_values",'0A000')
            for operation in ('INTERSECT', 'EXCEPT'):
                sql = ('SELECT value FROM business.timestamptz_values WHERE id IN (0,2,3) '
                       +operation+' SELECT value FROM business.timestamptz_values WHERE id IN (1,3)')
                oracle = sql.replace('business.timestamptz_values', 'timestamptz_values')
                expected = db.execute('SELECT value::VARCHAR FROM ('+oracle+') q').fetchall()
                saved = root/('timestamptz-'+operation.lower()+'.bound')
                saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                for strategy in ('shuffle', 'broadcast-right'):
                    options = ['--native-query', saved, '--partitions', '3', '--join-strategy', strategy]
                    job = root/(saved.stem+'-'+strategy)
                    output = execute_native(job, options)
                    physical = observed_native_plan(options, output)
                    exchange_kinds = [line.split()[line.split().index('kind')+1] for line in physical.splitlines()
                                      if line.startswith('exchange ')]
                    assert ' native_fragment\n' in physical and ' local_plan' not in physical, physical
                    if strategy == 'shuffle':
                        assert '0' in exchange_kinds and '1' not in exchange_kinds, physical
                    else:
                        assert '1' in exchange_kinds, physical
                    result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                                  if line.startswith('result='))
                    actual = db.execute('SELECT value::VARCHAR FROM read_parquet('+literal(result)+') q(value)').fetchall()
                    assert len(actual) == len(expected) and set(actual) == set(expected), (sql, strategy, actual, expected)
                    path = job/'observed-plan.txt'
                    path.write_text(physical)
                    evidence.append({'sql': sql, 'strategy': strategy, 'rows': len(actual), 'plan': str(path)})
            (root/'temporal-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_cases':parameter_count,'oids':[1083,1184],'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('temporal acceptance passed',flush=True);return
        if args.case=='timestamp':
            query("SET DateStyle='ISO, YMD'; SET TimeZone='Pacific/Honolulu'")
            def canonical(value):
                if value is None:return None
                if ' (BC)' in value:return value.replace(' (BC)','')+' BC'
                return value
            queries=[
                'SELECT id,value FROM business.timestamp_values ORDER BY value NULLS FIRST,id',
                'SELECT id,value FROM business.timestamp_values ORDER BY value DESC NULLS LAST,id',
                'SELECT value,COUNT(*) FROM business.timestamp_values GROUP BY value ORDER BY value NULLS FIRST',
                'SELECT a.id,b.id FROM business.timestamp_values a JOIN business.timestamp_values b ON a.value=b.value ORDER BY a.id,b.id',
                'SELECT MIN(value),MAX(value),COUNT(value),COUNT(DISTINCT value) FROM business.timestamp_values',
                'SELECT DISTINCT value FROM business.timestamp_values ORDER BY value NULLS LAST',
                'SELECT value FROM business.timestamp_values UNION SELECT value FROM business.timestamp_values ORDER BY value NULLS FIRST',
                'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) FROM business.timestamp_values ORDER BY id',
                "SELECT id,COALESCE(value,'1970-01-01'::timestamp),CASE WHEN id<3 THEN value ELSE NULL::timestamp END FROM business.timestamp_values ORDER BY id",
                "SELECT id FROM business.timestamp_values WHERE value='2000-02-29 12:34:56.123456'::timestamp ORDER BY id",
                'SELECT EXTRACT(SECOND FROM value) FROM business.timestamp_values '
                'WHERE id IN (0,1,2,4) ORDER BY id',
            ]
            evidence=[]
            for sql in queries:
                oracle=sql.replace('business.timestamp_values','timestamp_values')
                columns=db.execute(oracle).description
                projection=','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(len(columns)))
                rows=db.execute('SELECT '+projection+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(len(columns)))+')').fetchall()
                expected=[[canonical(v) for v in row] for row in rows]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                if sql in queries[:4]:
                    saved=root/('timestamp-plan-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                               '--shared-table', 'timestamp_values='+str(timestamp_file)]
                    physical = inspected_native_plan(saved, options)
                    saved.with_suffix('.txt').write_text(physical)
                    assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                evidence.append({'sql':sql,'rows':len(actual)})
            # Fixed canonical constants must survive other session output styles.
            date_sql = 'SELECT day FROM business.items WHERE id=0'
            timestamp_sql = ("SELECT '2000-02-29 12:34:56.123456'::timestamp "
                             "FROM business.timestamp_values WHERE id=0")
            assert query(date_sql) == [['2026-10-23']]
            assert query(timestamp_sql) == [['2000-02-29 12:34:56.123456']]
            query("BEGIN READ ONLY; SET LOCAL DateStyle='SQL, DMY'")
            assert query(date_sql) == [['23/10/2026']]
            assert query(timestamp_sql) == [['29/02/2000 12:34:56.123456']]
            query('ROLLBACK')
            assert query('SHOW DateStyle') == [['ISO, YMD']]
            assert query(date_sql) == [['2026-10-23']]
            assert query(timestamp_sql) == [['2000-02-29 12:34:56.123456']]
            assert query("SELECT '0001-01-01 01:02:03.000004 BC'::timestamp FROM business.timestamp_values WHERE id=0")==[['0001-01-01 01:02:03.000004 BC']]
            # PG binary timestamps use signed microseconds since 2000, including infinity sentinels.
            statement=b'timestamp_echo';sql=b'SELECT $1::timestamp AS value FROM business.timestamp_values WHERE id=0'
            client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,1114))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
            at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==1114,desc
            parameter_values=[(None,None),('2000-01-01 00:00:00',0),('1999-12-31 23:59:59.999999',-1),('2000-01-01 00:00:00.000001',1),('1970-01-01 00:00:00',-946684800000000),('infinity',2**63-1),('-infinity',-2**63)]
            for text in ('0001-01-01 01:02:03.000004 BC','10000-01-01 00:00:00'):
                native=text.replace(' BC','').split(' ')
                canonical_text=native[0]+' (BC) '+native[1] if text.endswith(' BC') else text
                micros=db.execute('SELECT epoch_us(?::TIMESTAMP)-946684800000000',[canonical_text]).fetchone()[0]
                parameter_values.append((text,micros))
            for index,(text,micros) in enumerate(parameter_values):
                for binary_input in (False,True):
                    raw=None if text is None else struct.pack('!q',micros) if binary_input else text.encode()
                    portal=('timestamp_'+str(index)+'_'+str(int(binary_input))).encode()
                    bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                    client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                    observed=[];errors=[];desc=None
                    while True:
                        kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                        if kind==b'E':errors.append(data)
                        if kind==b'T':desc=data
                        if kind==b'D':
                            length=struct.unpack_from('!i',data,2)[0];observed.append(None if length<0 else struct.unpack('!q',data[6:6+length])[0])
                        if kind==b'Z':break
                    assert not errors and observed==[micros],(text,observed,errors)
                    at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==1114 and struct.unpack_from('!H',desc,at+16)[0]==1,desc
            failed("SELECT ''::timestamp FROM business.timestamp_values",'22007')
            failed("SELECT '01:00:00+00'::timetz FROM business.timestamp_values",'0A000')
            query('ALTER FOREIGN TABLE business.timestamp_values ALTER COLUMN value TYPE timestamp(3)')
            failed('SELECT value FROM business.timestamp_values','0A000')
            query('ALTER FOREIGN TABLE business.timestamp_values ALTER COLUMN value TYPE timestamp(6)')
            assert len(query('SELECT value FROM business.timestamp_values'))==len(timestamp_values)
            (root/'timestamp-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_cases':len(parameter_values)*2,'oid':1114,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('timestamp acceptance passed',flush=True);return
        if args.case=='blob':
            query('SET bytea_output=hex')
            output_sql = 'SELECT value FROM business.blob_values WHERE id IN (0,2,5,7) ORDER BY id'
            hex_rows = [[r'\x'], [r'\x00015c80ff'], [None], [r'\x616263']]
            assert query(output_sql) == hex_rows
            for function in ('LENGTH', 'OCTET_LENGTH'):
                sql = (f'SELECT {function}(value) FROM business.blob_values '
                       'WHERE id IN (0,2,5,7) ORDER BY id')
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [['0'], ['5'], [None], ['3']], (sql, rows, errors)
                assert struct.unpack_from('!H', description)[0] == 1, (sql, description)
                field = description.index(b'\0', 2) + 1
                assert struct.unpack_from('!I', description, field + 6)[0] == 23, (sql, description)
            for expression, expected in (
                (r"value||'\x00ff'::BYTEA", [r'\x00ff', r'\x00015c80ff00ff', None]),
                (r"'\x00ff'::BYTEA||value", [r'\x00ff', r'\x00ff00015c80ff', None]),
                (r"value||'\x'::BYTEA", [r'\x', r'\x00015c80ff', None]),
                (r"'\x'::BYTEA||value", [r'\x', r'\x00015c80ff', None]),
                ("value||NULL::BYTEA", [None, None, None]),
                ("NULL::BYTEA||value", [None, None, None]),
            ):
                concat_sql = (f"SELECT {expression} AS joined FROM business.blob_values "
                              "WHERE id IN (0,2,5) ORDER BY id")
                rows, errors, description, _ = client.query(concat_sql)
                assert not errors and rows == [[value] for value in expected], (concat_sql, rows, errors)
                field = description.index(b'\0', 2) + 1
                assert struct.unpack_from('!I', description, field + 6)[0] == 17, (concat_sql, description)
            queries=[
                'SELECT id,value FROM business.blob_values ORDER BY value NULLS FIRST,id',
                'SELECT id,value FROM business.blob_values ORDER BY value NULLS LAST,id',
                'SELECT id,value FROM business.blob_values ORDER BY value DESC NULLS FIRST,id DESC',
                'SELECT id,value FROM business.blob_values ORDER BY value DESC NULLS LAST,id DESC',
                'SELECT value FROM business.blob_values WHERE id=5 ORDER BY value',
                "SELECT id FROM business.blob_values WHERE value='\\x00015c80ff'::bytea ORDER BY id",
                'SELECT value,COUNT(*) AS n FROM business.blob_values GROUP BY value ORDER BY value NULLS FIRST',
                'SELECT COUNT(value),COUNT(DISTINCT value) FROM business.blob_values',
                'SELECT DISTINCT value FROM business.blob_values ORDER BY value NULLS LAST',
                'SELECT a.id,b.id FROM business.blob_values a JOIN business.blob_values b ON a.value=b.value ORDER BY a.id,b.id',
                'SELECT a.id,b.id FROM business.blob_values a JOIN business.blob_values b ON a.value IS NOT DISTINCT FROM b.value ORDER BY a.id,b.id',
                'SELECT a.id,b.id FROM business.blob_values a LEFT JOIN business.blob_values b ON a.value=b.value ORDER BY a.id,b.id NULLS FIRST',
                "SELECT id,COALESCE(value,'\\x'::bytea) AS c,CASE WHEN id<3 THEN value ELSE NULL::bytea END AS v FROM business.blob_values ORDER BY id",
                'SELECT value FROM business.blob_values UNION SELECT value FROM business.blob_values ORDER BY value NULLS FIRST',
                'SELECT value FROM business.blob_values INTERSECT SELECT value FROM business.blob_values ORDER BY value NULLS FIRST',
                'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) AS n FROM business.blob_values ORDER BY id',
                'SELECT value FROM business.blob_values WHERE id<0',
                'SELECT value,COUNT(*) FROM business.blob_values GROUP BY ROLLUP(value) ORDER BY value NULLS FIRST,COUNT(*)',
            ]
            evidence=[]
            encoded_length = "SELECT LENGTH(value,'UTF8') FROM business.blob_values WHERE id=7"
            tags = []
            rows, errors, description, _ = client.query(encoded_length, command_tags=tags)
            assert [error['C'] for error in errors] == ['0A000'], (encoded_length, errors)
            assert not rows and description is None and not tags, (encoded_length, rows, description, tags)
            for function, factor in (('LENGTH', 1), ('OCTET_LENGTH', 1), ('BIT_LENGTH', 8)):
                sql = f'SELECT {function}(value) FROM business.blob_values ORDER BY id'
                expected = [[None if value is None else str(len(value) * factor)] for value in blob_values]
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == expected and description, (sql, rows, errors)
                assert struct.unpack_from('!H', description)[0] == 1, (sql, description)
                name_end = description.index(b'\0', 2)
                assert struct.unpack_from('!I', description, name_end + 7)[0] == 23, (sql, description)
                evidence.append({'sql': sql, 'rows': len(rows)})
            for sql in queries:
                oracle=sql.replace('business.blob_values','blob_values').replace("'\\x00015c80ff'::bytea","from_hex('00015c80ff')").replace("'\\x'::bytea","from_hex('')")
                expected=[[None if v is None else '\\x'+v.hex() if isinstance(v,bytes) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                record={'sql':sql,'rows':len(actual)}
                if sql in (queries[0],queries[6],queries[9]):
                    saved=root/('blob-plan-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                               '--shared-table', 'blob_values='+str(blob_file)]
                    physical = inspected_native_plan(saved, options)
                    plan_file=saved.with_suffix('.txt');plan_file.write_text(physical);record['physical_plan']=str(plan_file)
                    assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                evidence.append(record)
            query('SET bytea_output=escape')
            assert query(output_sql) == [[''], [r'\000\001\\\200\377'], [None], ['abc']]
            statement=b'blob_echo'
            sql=b'SELECT $1::bytea AS value FROM business.blob_values WHERE id=0'
            client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,17))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
            at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==17,desc
            values=[None,b'',b'\x00',bytes([0,1,92,128,255]),bytes(range(256)),bytes(range(256))*16]
            def echo(value,index,binary_input):
                raw=value if binary_input or value is None else ('\\x'+value.hex()).encode()
                portal=('blob_'+str(index)+'_'+str(int(binary_input))).encode()
                bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                observed=[];errors=[];description=None
                while True:
                    kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                    if kind==b'E':errors.append(data)
                    if kind==b'T':description=data
                    if kind==b'D':
                        assert struct.unpack_from('!H',data)[0]==1;length=struct.unpack_from('!i',data,2)[0]
                        observed.append(None if length<0 else data[6:6+length])
                    if kind==b'Z':break
                return observed,errors,description
            for index,value in enumerate(values):
                for binary_input in (False,True):
                    observed,errors,desc=echo(value,index,binary_input);assert not errors and observed==[value],(value,observed,errors)
                    at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==17 and struct.unpack_from('!H',desc,at+16)[0]==1,desc
            observed,errors,_=echo(b'x'*4097,99,True);assert not observed and errors and b'4096' in errors[0],(observed,errors)
            query('SET bytea_output=hex')
            assert query(output_sql) == hex_rows
            assert query('SELECT COUNT(*) FROM business.blob_values WHERE value IS NULL') == [['1']]
            failed('SELECT SUM(value) FROM business.blob_values','42883')
            query('ALTER FOREIGN TABLE business.blob_values ALTER COLUMN value TYPE TEXT');failed('SELECT value FROM business.blob_values','0A000')
            query('ALTER FOREIGN TABLE business.blob_values ALTER COLUMN value TYPE BYTEA');assert len(query('SELECT value FROM business.blob_values'))==len(blob_values)
            (root/'blob-acceptance.json').write_text(json.dumps({'queries':evidence,'parameters':[None if v is None else v.hex() for v in values],'input_formats':['text','binary'],'output_format':'binary','bytea_output_escape':True,'oid':17,'constant_parameter_limit':4096,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS BLOB/bytea empty vs NULL, arbitrary bytes, Hash/Range, text/binary parameters/results and bounds',flush=True)
            return
        if args.case=='uuid':
            queries=[
                'SELECT id,value FROM business.uuid_values ORDER BY value NULLS FIRST,id',
                'SELECT id,value FROM business.uuid_values ORDER BY value NULLS LAST,id',
                'SELECT id,value FROM business.uuid_values ORDER BY value DESC NULLS FIRST,id DESC',
                'SELECT id,value FROM business.uuid_values ORDER BY value DESC NULLS LAST,id DESC',
                'SELECT value FROM business.uuid_values WHERE id=4 ORDER BY value',
                "SELECT id FROM business.uuid_values WHERE value='80000000-0000-0000-0000-000000000000'::uuid ORDER BY id",
                "SELECT id FROM business.uuid_values WHERE value>'7fffffff-ffff-ffff-ffff-ffffffffffff'::uuid ORDER BY id",
                'SELECT value,COUNT(*) AS n FROM business.uuid_values GROUP BY value ORDER BY value NULLS FIRST',
                'SELECT COUNT(value),COUNT(DISTINCT value) FROM business.uuid_values',
                'SELECT DISTINCT value FROM business.uuid_values ORDER BY value NULLS LAST',
                'SELECT a.id,b.id FROM business.uuid_values a JOIN business.uuid_values b ON a.value=b.value ORDER BY a.id,b.id',
                'SELECT a.id,b.id FROM business.uuid_values a JOIN business.uuid_values b ON a.value IS NOT DISTINCT FROM b.value ORDER BY a.id,b.id',
                'SELECT a.id,b.id FROM business.uuid_values a LEFT JOIN business.uuid_values b ON a.value=b.value ORDER BY a.id,b.id NULLS FIRST',
                "SELECT id,COALESCE(value,'00000000-0000-0000-0000-000000000000'::uuid) AS c,CASE WHEN id<3 THEN value ELSE NULL::uuid END AS v FROM business.uuid_values ORDER BY id",
                'SELECT value FROM business.uuid_values UNION SELECT value FROM business.uuid_values ORDER BY value NULLS FIRST',
                'SELECT value FROM business.uuid_values INTERSECT SELECT value FROM business.uuid_values ORDER BY value NULLS FIRST',
                'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) AS n FROM business.uuid_values ORDER BY id',
                'SELECT value FROM business.uuid_values WHERE id<0',
                'SELECT value,COUNT(*) FROM business.uuid_values GROUP BY ROLLUP(value) ORDER BY value NULLS FIRST,COUNT(*)',
            ]
            evidence=[]
            for sql in queries:
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(sql.replace('business.uuid_values','uuid_values')).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                record={'sql':sql,'rows':len(actual)}
                if sql in (queries[0],queries[7],queries[10]):
                    saved=root/('uuid-plan-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                               '--shared-table', 'uuid_values='+str(uuid_file)]
                    physical = inspected_native_plan(saved, options)
                    plan_file=saved.with_suffix('.txt');plan_file.write_text(physical);record['physical_plan']=str(plan_file)
                    assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                evidence.append(record)
            rows,errors,desc,_=client.query('SELECT value FROM business.uuid_values ORDER BY id LIMIT 1');assert not errors,errors
            at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==2950,desc
            # Statement and Portal Describe, native PG UUID binary parameters/results.
            sql=b'SELECT $1::uuid AS value FROM business.uuid_values WHERE id=0'
            client.socket.sendall(packet(b'P',b'uuid_binary\0'+sql+b'\0'+struct.pack('!HI',1,2950))+packet(b'D',b'Suuid_binary\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
            at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==2950,desc
            values=['00000000-0000-0000-0000-000000000000','80000000-0000-0000-0000-000000000000','ffffffff-ffff-ffff-ffff-ffffffffffff',None]
            for i,value in enumerate(values):
                raw=None if value is None else bytes.fromhex(value.replace('-',''));portal=('uuid_'+str(i)).encode()
                bind=portal+b'\0uuid_binary\0'+struct.pack('!HHH',1,1,1)+struct.pack('!i',-1 if raw is None else 16)+(raw or b'')+struct.pack('!HH',1,1)
                client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                observed=[];description=None
                while True:
                    kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                    assert kind!=b'E',data
                    if kind==b'T':description=data
                    if kind==b'D':
                        assert struct.unpack_from('!H',data)[0]==1;length=struct.unpack_from('!i',data,2)[0]
                        assert length in (-1,16),data;observed.append(None if length<0 else data[6:])
                    if kind==b'Z':break
                assert observed==[raw] and description is not None,(observed,description)
                at=description.index(b'\0',2)+1;assert struct.unpack_from('!I',description,at+6)[0]==2950 and struct.unpack_from('!H',description,at+16)[0]==1,description
            failed("SELECT 'invalid'::uuid FROM business.uuid_values",'22P02')
            failed('SELECT SUM(value) FROM business.uuid_values','42883')
            query('ALTER FOREIGN TABLE business.uuid_values ALTER COLUMN value TYPE TEXT');failed('SELECT value FROM business.uuid_values','0A000')
            query('ALTER FOREIGN TABLE business.uuid_values ALTER COLUMN value TYPE UUID')
            assert len(query('SELECT value FROM business.uuid_values'))==7
            (root/'uuid-acceptance.json').write_text(json.dumps({'queries':evidence,'binary_parameters':values,'oid':2950,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS UUID source/literals/NULL/comparison/group/Join/sort, native binary parameters/results and Describe',flush=True)
            return
        if args.case=='conditional-decimal-avg':
            average_evidence=[]
            # Unconstrained NULL must not turn fractional CASE/COALESCE input
            # into DECIMAL(38,0) before SUM. Explicit fixed types still bind.
            for precision,scale in [(5,2),(7,2),(9,9),(18,18)]:
                value='d'+str(precision)+'_'+str(scale)
                for expression in [
                    'CASE WHEN id=0 THEN '+value+' ELSE NULL END',
                    'CASE WHEN id=0 THEN NULL ELSE '+value+' END',
                    'CASE id WHEN 0 THEN '+value+' ELSE NULL END',
                    'COALESCE('+value+',NULL)',
                    'COALESCE(NULL,'+value+')',
                    'CASE WHEN id=0 THEN '+value+' ELSE NULL::DECIMAL(38,0) END',
                    'CAST(CASE WHEN id=0 THEN '+value+' ELSE NULL END AS DECIMAL(38,0))',
                ]:
                    sql='SELECT SUM('+expression+') FROM business.demand_avg'
                    average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
                for predicate in ['id=2','id<0']:
                    sql='SELECT SUM(CASE WHEN id>=0 THEN '+value+' ELSE NULL END) FROM business.demand_avg WHERE '+predicate
                    average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
            for precision,scale in [(5,2),(7,2),(9,9),(18,0),(18,18)]:
                value='d'+str(precision)+'_'+str(scale)
                for aggregate in ['AVG('+value+')','AVG(DISTINCT '+value+')',
                                  'AVG('+value+') FILTER(WHERE id<>1)']:
                    producer='SELECT '+aggregate+' FROM business.demand_avg'
                    for sql in [
                        'SELECT CASE WHEN (SELECT COUNT(*) FROM business.demand_avg)>0 THEN ('+producer+') ELSE 7 END',
                        'SELECT CASE WHEN id=0 THEN ('+producer+') ELSE 7 END FROM business.demand_avg ORDER BY id',
                        'SELECT COALESCE(('+producer+' WHERE id<0),('+producer+'))',
                        'SELECT ('+producer+' WHERE id=2)',
                        'VALUES (COALESCE(('+producer+' WHERE id<0),('+producer+')))',
                    ]:
                        average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
            # Native Binder owns accumulator typing and conditional evaluation.
            for expression in ['AVG(d4_2)','AVG(d19_2)','AVG(d38_0)','SUM(d7_2)',
                               'AVG(CAST(d18_0 AS DECIMAL(7,2)))',
                               'AVG(CAST(MOD(id,0) AS DECIMAL(7,2)))']:
                sql='SELECT CASE WHEN (SELECT COUNT(*) FROM business.demand_avg)>0 THEN 7 ELSE (SELECT '+expression+' FROM business.demand_avg) END'
                average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
            grouped='SELECT AVG(d7_2) FROM business.demand_avg GROUP BY id'
            for condition in ['>0','=0']:
                sql='SELECT CASE WHEN (SELECT COUNT(*) FROM business.demand_avg)'+condition+' THEN 7 ELSE ('+grouped+') END'
                average_evidence.append(native_oracle(sql,reference=sql.replace('business.demand_avg','demand_avg'),
                    error=('21000','SCALAR_SUBQUERY_TOO_MANY_ROWS'),reference_error='more than one row'))
            (root/'conditional-decimal-avg-acceptance.json').write_text(json.dumps(average_evidence,indent=2)+'\n')
            print('PASS conditional bounded DECIMAL AVG and retained error boundaries',flush=True)
            return
        if args.case in ('domain-adoption', 'nested-distinct-hash', 'nested-slice-distinct', 'derived-slice-demand', 'cte-slice-demand', 'slice-combination-audit', 'parameter-acl', 'parameter-prefix', 'parameter-slice', 'constant-slice', 'parameter-slice-audit', 'global-aggregate-slice', 'correlated-slice', 'correlated-top-one', 'postgroup-quantified', 'grouped-distinct', 'mixed-distinct', 'distinct-quantified', 'distinct-scalar', 'distinct-scalar-audit', 'mixed-numeric-quantified', 'grouped-quantified', 'aggregate-quantified', 'aggregate-operand-quantified', 'simple-case-nested', 'conditional-nested-cardinality', 'grouped-nested-cardinality', 'implicit-partition-prefix', 'partition-window-prefix', 'filtered-window-aggregate', 'filtered-window-prefix', 'window-consumer-audit', 'typed-scalar', 'nested-scalar', 'correlated-quantified', 'closeout-audit', 'window-prefix', 'grouping-series', 'expression-exists', 'boolean-exists', 'compound-exists', 'comparison-exists', 'window-initialization', 'calendar-expression', 'aggregate-demand'):
            evidence=[];error_evidence=[]
            timing_phase('oracle_start')
            oracle_data=root/'aggregate-oracle';run([install/'bin/initdb','-D',oracle_data,'-A','trust','--no-locale','--encoding=UTF8'])
            oracle_log=(root/'aggregate-oracle.log').open('w');logs.append(oracle_log)
            oracle_process=subprocess.Popen([str(install/'bin/postgres'),'-D',str(oracle_data),'-k',str(sockets),'-p','55440','-h',''],stdout=oracle_log,stderr=oracle_log);children.append(oracle_process)
            deadline=time.monotonic()+15
            while True:
                if subprocess.run([str(install/'bin/pg_isready'),'-h',str(sockets),'-p','55440','-d','postgres','-U',getpass.getuser()],capture_output=True).returncode:
                    assert oracle_process.poll() is None and time.monotonic()<deadline,(root/'aggregate-oracle.log').read_text();time.sleep(.02);continue
                try:oracle_client=Client(sockets/'.s.PGSQL.55440');clients.append(oracle_client);break
                except OSError:
                    assert oracle_process.poll() is None and time.monotonic()<deadline,(root/'aggregate-oracle.log').read_text();time.sleep(.02)
            timing_phase('scenario_execution')
            def oracle(sql):
                rows,errors,_,_=oracle_client.query(sql);assert not errors,(sql,errors);return rows
            assert oracle('SHOW shared_preload_libraries')==[['']]
            oracle("CREATE TEMP TABLE items AS SELECT i::integer id,(i*10)::bigint amount,CASE WHEN i%5=0 THEN NULL ELSE '你好' END::text label,CASE WHEN i%7=0 THEN NULL ELSE i%2=0 END::boolean active,DATE '2026-10-23' AS day FROM generate_series(0,22) t(i)")
            def check(sql,ordered=True):
                if args.case in ('aggregate-demand','window-prefix','calendar-expression') or (args.case=='expression-exists' and 'generate_series(' not in prepared_reference(sql,oracle_prepared)):
                    reference=None
                    if sql.startswith('EXECUTE scalar_case_parameter('):
                        argument=sql[len('EXECUTE scalar_case_parameter('):-1]
                        reference='SELECT id,CASE WHEN id<=CAST('+argument+' AS INTEGER) THEN 7 ELSE (SELECT id FROM read_parquet('+literal(typed)+')) END v FROM read_parquet('+literal(typed)+') LIMIT 1'
                    record=native_baseline(sql,reference=reference,ordered=ordered);evidence.append(record);return record.get('rows',[])
                expected=oracle(sql.replace('business.items','items').replace('business.money','money').replace('business.date_values','date_values'))
                rows,errors,_,_=client.query(sql);assert not errors,(sql,errors)
                if not ordered:
                    actual_bag=Counter(map(tuple,rows));expected_bag=Counter(map(tuple,expected));assert actual_bag==expected_bag,(sql,actual_bag,expected_bag)
                    evidence.append({'sql':sql,'rows':len(rows),'comparison':'bag; SQL has no ORDER BY'});return expected
                assert len(rows)==len(expected),(sql,len(rows),len(expected))
                for actual,wanted in zip(rows,expected):
                    assert len(actual)==len(wanted),(sql,actual,wanted)
                    for a,b in zip(actual,wanted):
                        if a==b:continue
                        assert a is not None and b is not None,(sql,actual,wanted)
                        try:av,bv=Decimal(a),Decimal(b)
                        except Exception:raise AssertionError((sql,actual,wanted))
                        assert abs(av-bv)<=Decimal('1e-10')*max(1,abs(bv)),(sql,actual,wanted)
                evidence.append({'sql':sql,'rows':len(rows)});return expected
            if args.case=='domain-adoption':
                from sql_domain_cases import run as run_domain_cases
                run_domain_cases(client,oracle,root,native_baseline)
                return
            if args.case in ('nested-slice-distinct','nested-distinct-hash'):
                results=[];failures=[];native_plans=[]
                if args.case=='nested-distinct-hash':query('SET enable_sort=off');oracle('SET enable_sort=off')
                inner='(SELECT c.v FROM (VALUES (1,7,1),(1,8,2),(2,NULL::integer,1)) c(k,v,s) WHERE c.k=b.k ORDER BY c.s LIMIT $1 OFFSET $2)'
                if args.case=='nested-distinct-hash':inner=inner.replace(' ORDER BY c.s','')
                middle='(VALUES (1,1),(1,2),(1,3),(2,1),(2,2),(3,1)) b(k,s)'
                outer='(VALUES (1),(2),(3),(4)) a(k)'
                for hashed in (['on'] if args.case=='nested-distinct-hash' else ['on','off']):
                    query('SET enable_hashagg='+hashed);oracle('SET enable_hashagg='+hashed)
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for name,value,where,ordering in [
                            ('duplicates',inner,'',''),
                            ('ordered',inner,'',' ORDER BY 1'),
                            ('null_and_value','CASE WHEN b.s=1 THEN '+inner+' ELSE 7 END','',''),
                            ('empty',inner,' AND FALSE',''),
                            ('unselected','CASE WHEN b.k>0 THEN 7 ELSE '+inner+' END','',''),
                        ]:
                            body=f'SELECT a.k,(SELECT DISTINCT {value} FROM {middle} WHERE b.k=a.k{where}{ordering}) FROM {outer} ORDER BY a.k'
                            sql='PREPARE distinct_nested(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            if name=='duplicates':native_plans.append({'hashagg':hashed,'mode':mode,'plan':json.loads(oracle('EXPLAIN (FORMAT JSON) EXECUTE distinct_nested(1,0)')[0][0])})
                            for arguments in ['1,0','0,0','NULL,0','1,-1','-1,0','-1,-1']:
                                execute='EXECUTE distinct_nested('+arguments+')';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                if pg_errors:
                                    state=pg_errors[0]['C'];message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                                    assert errors and message in errors[0]['M'],(name,hashed,mode,arguments,rows,errors,pg_errors)
                                    failures.append({'name':name,'hashagg':hashed,'mode':mode,'arguments':arguments,'pg':state,'cpp':errors[0]['C']})
                                else:
                                    assert not errors and rows==expected,(name,hashed,mode,arguments,rows,errors,expected)
                                    results.append({'name':name,'hashagg':hashed,'mode':mode,'arguments':arguments,'rows':rows})
                            query('DEALLOCATE distinct_nested');oracle('DEALLOCATE distinct_nested')
                        for name,value,state in [
                            ('third_row','CASE WHEN b.s=3 THEN '+inner+' ELSE 7 END','2201X'),
                            ('first_limit','CASE WHEN b.s=1 THEN (SELECT c.v FROM (VALUES (1,7)) c(k,v) WHERE c.k=b.k LIMIT $1) ELSE '+inner+' END','2201W'),
                        ]:
                            body=f'SELECT (SELECT DISTINCT {value} FROM {middle} WHERE b.k=a.k) FROM (VALUES (1)) a(k)'
                            sql='PREPARE distinct_error(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            rows,errors,_,_=client.query('EXECUTE distinct_error(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE distinct_error(-1,-1)')
                            message={'2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                            assert pg_errors and pg_errors[0]['C']==state and errors and message in errors[0]['M'],(name,hashed,mode,rows,errors,pg_errors)
                            failures.append({'name':name,'hashagg':hashed,'mode':mode,'pg':state,'cpp':errors[0]['C']});query('DEALLOCATE distinct_error');oracle('DEALLOCATE distinct_error')
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    decimal='1234567890123456789012345678.1234567890'
                    typed=inner.replace('(1,7,1),(1,8,2),(2,NULL::integer,1)',f'(1,{decimal}::numeric(38,10),1),(1,{decimal}::numeric(38,10),2),(2,NULL::numeric(38,10),1)')
                    scalar=f'(SELECT DISTINCT {typed} FROM {middle} WHERE b.k=a.k)'
                    body=f'WITH d AS NOT MATERIALIZED (SELECT a.k,{scalar} v FROM {outer}) SELECT k,v,v={decimal}::numeric(38,10),v=1234567890123456789012345678.1234567891::numeric(38,10) FROM d ORDER BY k'
                    sql='PREPARE distinct_numeric(bigint,bigint) AS '+body;query(sql);oracle(sql)
                    for arguments in ['1,0','1,1','0,0']:
                        execute='EXECUTE distinct_numeric('+arguments+')';expected=oracle(execute);rows=query(execute)
                        assert rows==expected,(mode,execute,rows,expected)
                        results.append({'name':'numeric38_cte_copy','mode':mode,'arguments':arguments,'rows':rows})
                    query('DEALLOCATE distinct_numeric');oracle('DEALLOCATE distinct_numeric')
                def native_nodes(value):
                    if isinstance(value,dict):
                        if 'Node Type' in value:yield value
                        for child in value.values():yield from native_nodes(child)
                    elif isinstance(value,list):
                        for child in value:yield from native_nodes(child)
                for entry in native_plans:
                    kinds={(n['Node Type'],n.get('Strategy')) for n in native_nodes(entry['plan'])}
                    if args.case=='nested-distinct-hash':assert ('Aggregate','Hashed') in kinds,(entry,kinds)
                    else:assert ('Unique',None) in kinds and ('Sort',None) in kinds,(entry,kinds)
                filename='nested-distinct-hash-acceptance.json' if args.case=='nested-distinct-hash' else 'nested-distinct-acceptance.json'
                (root/filename).write_text(json.dumps({'results':results,'errors':failures,'native_plans':native_plans},indent=2)+'\n')
                print('PASS nested DISTINCT '+str(len(results))+' PG results and '+str(len(failures))+' errors',flush=True);return
            if args.case=='derived-slice-demand':
                rhs='(VALUES (1,70,1),(1,80,2),(2,90,1)) b(k,v,s)'
                lhs='(VALUES (1),(2),(3)) a(k)'
                base=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) v FROM {lhs}'
                failures=[]
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    for depth in [1,3,5]:
                        body=base
                        for layer in range(depth-1):body=f'SELECT k,v FROM ({body}) layer_{layer}'
                        for name,projection in [('case','CASE WHEN k>0 THEN 7 ELSE v END'),('coalesce','COALESCE(k,v)'),('boolean','k>0 OR v>0')]:
                            sql=f'PREPARE derived_{name}(bigint,bigint) AS SELECT k,{projection} FROM ({body}) input ORDER BY k';query(sql);oracle(sql)
                            for arguments in ['1,0','-1,-1']:check(f'EXECUTE derived_{name}({arguments})')
                            query('DEALLOCATE derived_'+name);oracle('DEALLOCATE derived_'+name)
                    sql=f'PREPARE derived_used(bigint,bigint) AS SELECT k,CASE WHEN k=1 THEN v ELSE 7 END FROM ({base}) input ORDER BY k';query(sql);oracle(sql);check('EXECUTE derived_used(1,0)')
                    rows,errors,_,_=client.query('EXECUTE derived_used(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE derived_used(-1,-1)')
                    assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and 'OFFSET must not be negative' in pg_errors[0]['M'],(rows,errors,pg_errors)
                    failures.append({'mode':mode,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']});query('DEALLOCATE derived_used');oracle('DEALLOCATE derived_used')
                admission=[]
                for sql in [
                    'WITH RECURSIVE t(v) AS (SELECT id FROM business.items WHERE id=0 UNION ALL SELECT v+1 FROM t WHERE v<3) SELECT v FROM t',
                    'WITH changed AS (DELETE FROM business.items WHERE id<0 RETURNING id) SELECT id FROM changed',
                ]:
                    rows,errors,_,_=client.query(sql)
                    assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                    admission.append({'sql':sql,'state':errors[0]['C']})
                (root/'derived-slice-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'admission':admission},indent=2)+'\n')
                print('PASS derived slice demand '+str(len(evidence))+' PG results and '+str(len(failures))+' demand errors',flush=True);return
            if args.case=='cte-slice-demand':
                rhs='(VALUES (1,70,1),(1,80,2),(2,90,1)) b(k,v,s)'
                lhs='(VALUES (1),(2),(3)) a(k)'
                value=f'(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2)'
                body=f'SELECT a.k,{value} v FROM {lhs}'
                failures=[]
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    cases=[
                        ('case',f'WITH x AS ({body}) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
                        ('coalesce',f'WITH x AS ({body}) SELECT k,COALESCE(k,v) FROM x ORDER BY k'),
                        ('boolean',f'WITH x AS ({body}) SELECT k,k>0 OR v>0 FROM x ORDER BY k'),
                        ('explicit',f'WITH x AS NOT MATERIALIZED ({body}) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
                        ('columnalias',f'WITH x(external_k,external_v) AS ({body}) SELECT external_k,CASE WHEN external_k>0 THEN 7 ELSE external_v END FROM x ORDER BY external_k'),
                        ('one_row',f'WITH x AS (SELECT 1 k,(SELECT b.v FROM {rhs} WHERE b.k=1 ORDER BY b.s LIMIT $1 OFFSET $2) v) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
                        ('mapped','WITH x AS (SELECT a.id k,(SELECT b.amount FROM business.items b WHERE b.id=a.id ORDER BY b.amount LIMIT $1 OFFSET $2) v FROM business.items a WHERE a.id BETWEEN 1 AND 2) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
                    ]
                    for name,sql in cases:
                        prepare=f'PREPARE cte_{name}(bigint,bigint) AS '+sql;query(prepare);oracle(prepare.replace('business.items','items'))
                        for arguments in ['1,0','0,1','-1,-1']:check(f'EXECUTE cte_{name}({arguments})')
                        query('DEALLOCATE cte_'+name);oracle('DEALLOCATE cte_'+name)
                    for name,sql in [
                        ('demand',f'WITH x AS ({body}) SELECT k,CASE WHEN k=1 THEN v ELSE 7 END FROM x ORDER BY k'),
                        ('materialized',f'WITH x AS MATERIALIZED ({body}) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
                    ]:
                        prepare=f'PREPARE cte_{name}(bigint,bigint) AS '+sql;query(prepare);oracle(prepare);check(f'EXECUTE cte_{name}(1,0)')
                        execute=f'EXECUTE cte_{name}(-1,-1)';rows,errors,_,_=client.query(execute);_,pg_errors,_,_=oracle_client.query(execute)
                        assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and 'OFFSET must not be negative' in pg_errors[0]['M'],(execute,rows,errors,pg_errors)
                        failures.append({'mode':mode,'sql':execute,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                        query('DEALLOCATE cte_'+name);oracle('DEALLOCATE cte_'+name)
                (root/'cte-slice-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
                print('PASS CTE slice demand '+str(len(evidence))+' PG results and '+str(len(failures))+' demand errors',flush=True);return
            if args.case=='slice-combination-audit':
                rhs='(VALUES (1,7,1),(1,8,2),(2,9,1)) b(k,v,s)'
                lhs='(VALUES (1),(2),(3)) a(k)'
                value=f'(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2)'
                bodies=[
                    ('inline',f'WITH x AS (SELECT a.k,{value} v FROM {lhs}) SELECT k,v FROM x ORDER BY k'),
                    ('shared',f'WITH x AS MATERIALIZED (SELECT a.k,{value} v FROM {lhs}) SELECT l.k,l.v,r.v FROM x l JOIN x r ON l.k=r.k ORDER BY l.k'),
                    ('set',f'SELECT a.k,{value} v FROM {lhs} UNION ALL SELECT 4,NULL::integer ORDER BY 1'),
                    ('join',f'SELECT a.k,{value} v FROM {lhs} LEFT JOIN (VALUES (1),(2)) c(k) ON a.k=c.k ORDER BY a.k'),
                    ('inline_unread',f'WITH x AS (SELECT a.k,{value} v FROM {lhs}) SELECT CASE WHEN l.k>0 THEN 7 ELSE l.v END FROM x l ORDER BY l.k'),
                    ('nested',f'SELECT a.k,(SELECT (SELECT c.v FROM (VALUES (1,7,1),(1,8,2),(2,9,1)) c(k,v,s) WHERE c.k=b.k ORDER BY c.s LIMIT $1 OFFSET $2) FROM (VALUES (1),(2),(3)) b(k) WHERE b.k=a.k) FROM {lhs} ORDER BY a.k'),
                    ('shared_prefix',f'WITH x AS MATERIALIZED (SELECT a.k,{value} v FROM {lhs}) SELECT k,v FROM x ORDER BY k DESC LIMIT 1'),
                    ('shared_unread',f'WITH x AS MATERIALIZED (SELECT a.k,{value} v FROM {lhs}) SELECT CASE WHEN l.k>0 THEN 7 ELSE l.v END FROM x l ORDER BY l.k'),
                ]
                probes=[]
                for name,body in bodies:
                    sql=f'PREPARE comb_{name}(bigint,bigint) AS '+body;oracle(sql);_,prepare_errors,_,_=client.query(sql)
                    if prepare_errors:
                        probes.append({'name':name,'stage':'PREPARE','sql':sql,'errors':prepare_errors});oracle('DEALLOCATE comb_'+name);continue
                    for arguments in ['1,0','0,1','-1,-1']:
                        sql=f'EXECUTE comb_{name}({arguments})';expected,pg_errors,_,_=oracle_client.query(sql);rows,errors,_,_=client.query(sql)
                        if not errors and not pg_errors:assert rows==expected,(sql,rows,expected)
                        probes.append({'name':name,'sql':sql,'expected':expected,'pg_errors':pg_errors,'rows':rows,'errors':errors,'matched':not errors and not pg_errors and rows==expected})
                    query('DEALLOCATE comb_'+name);oracle('DEALLOCATE comb_'+name)
                (root/'slice-combination-audit.json').write_text(json.dumps({'probes':probes},indent=2)+'\n')
                print('AUDIT slice combinations '+str(len(probes))+' probes recorded',flush=True);return
            if args.case=='constant-slice':
                rhs='(VALUES (1,7,1),(1,8,2),(1,9,3),(2,NULL::integer,1)) b(k,v,s)'
                lhs='(VALUES (1),(2),(3)) a(k)'
                for limit,offset in [('1+0','3-2'),('6/3','5%2'),('2*2-3','-(-1)'),('9223372036854775806::bigint+1','1'),('1','NULL::bigint+1'),('NULL::bigint+1','1'),("'-9223372036854775808'::bigint % -1",'0'),("'2'::smallint+'1'::smallint",'1')]:
                    check(f'SELECT a.k,8 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT ({limit}) OFFSET ({offset})) FROM {lhs} ORDER BY a.k')
                    check(f'SELECT a.k,(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k LIMIT ({limit}) OFFSET ({offset})) FROM {lhs} ORDER BY a.k')
                errors_checked=[]
                for bound,code in [('1/0','22012'),('2147483647+1','22003'),("'9223372036854775807'::bigint+1",'22003'),("'-9223372036854775808'::bigint / -1",'22003'),("'32767'::smallint+'1'::smallint",'22003')]:
                    sql=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT ({bound})) FROM {lhs} ORDER BY a.k'
                    rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
                    assert errors and errors[0]['C'] in (code,'0A000') and pg_errors and pg_errors[0]['C']==code,(sql,rows,errors,pg_errors)
                    errors_checked.append({'sql':sql,'cpp':errors[0]['C'],'pg':code})
                (root/'constant-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':errors_checked},indent=2)+'\n')
                print('PASS constant slice '+str(len(evidence))+' PG results and '+str(len(errors_checked))+' arithmetic error/gate boundaries',flush=True);return
            if args.case in ('parameter-acl','parameter-prefix','parameter-slice','parameter-slice-audit'):
                rhs='(VALUES (1,7,1),(1,8,2),(2,9,1)) b(k,v,s)'
                lhs='(VALUES (1),(2),(3)) a(k)'
                errors_checked=[]
                for mode in ([] if args.case=='parameter-acl' else ['force_custom_plan','force_generic_plan']):
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    for name,body in [
                        ('scalar',f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
                        ('quantified',f'SELECT a.k,7 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
                        ('aggregate',f'SELECT a.k,(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
                        ('having',f'SELECT a.k,NULL::integer NOT IN(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k HAVING COUNT(*)=0 LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
                        ('exists',f'SELECT a.k,EXISTS(SELECT 1 FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
                    ]:
                        if args.case=='parameter-prefix':break
                        sql=f'PREPARE slice_{name}(bigint,bigint) AS '+body;query(sql);oracle(sql)
                        for arguments in ['1,0','0,1','1,1','1,NULL','NULL,1']:
                            check(f'EXECUTE slice_{name}({arguments})')
                        if name!='scalar':check(f'EXECUTE slice_{name}(NULL,NULL)')
                        for arguments,part in [('-1,0','LIMIT'),('1,-1','OFFSET'),('-1,-1','OFFSET')]:
                            sql=f'EXECUTE slice_{name}({arguments})';rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
                            assert errors and errors[0]['C']=='XX000' and part+' must not be negative' in errors[0]['M'] and pg_errors and part+' must not be negative' in pg_errors[0]['M'],(sql,rows,errors,pg_errors)
                            errors_checked.append({'mode':mode,'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C'],'kind':part})
                        query('DEALLOCATE slice_'+name);oracle('DEALLOCATE slice_'+name)
                    if args.case!='parameter-prefix':
                        absent=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM (VALUES (3),(4)) a(k) ORDER BY a.k'
                        query('PREPARE slice_absent(bigint,bigint) AS '+absent);oracle('PREPARE slice_absent(bigint,bigint) AS '+absent);check('EXECUTE slice_absent(1,0)')
                        rows,errors,_,_=client.query('EXECUTE slice_absent(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE slice_absent(-1,-1)')
                        assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and 'OFFSET must not be negative' in pg_errors[0]['M'],(errors,pg_errors)
                        errors_checked.append({'mode':mode,'sql':'EXECUTE slice_absent(-1,-1)','cpp':errors[0]['C'],'pg':pg_errors[0]['C'],'kind':'empty RHS OFFSET'})
                        query('DEALLOCATE slice_absent');oracle('DEALLOCATE slice_absent')
                        large=f'SELECT a.k,8 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'
                        query('PREPARE slice_large(bigint,bigint) AS '+large);oracle('PREPARE slice_large(bigint,bigint) AS '+large)
                        check('EXECUTE slice_large(9223372036854775807,1)');check('EXECUTE slice_large(9223372036854775807,9223372036854775807)')
                        query('DEALLOCATE slice_large');oracle('DEALLOCATE slice_large')
                        ordered=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) AS v FROM {lhs} ORDER BY v LIMIT 1'
                        query('PREPARE slice_ordered(bigint,bigint) AS '+ordered);oracle('PREPARE slice_ordered(bigint,bigint) AS '+ordered)
                        rows,errors,_,_=client.query('EXECUTE slice_ordered(2,0)');_,pg_errors,_,_=oracle_client.query('EXECUTE slice_ordered(2,0)')
                        assert errors and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(errors,pg_errors)
                        errors_checked.append({'mode':mode,'sql':'EXECUTE slice_ordered(2,0)','cpp':errors[0]['C'],'pg':pg_errors[0]['C'],'kind':'guarded sort'})
                        query('DEALLOCATE slice_ordered');oracle('DEALLOCATE slice_ordered')
                    if args.case!='parameter-prefix':
                        grouped='(VALUES (1,1,7,1),(1,1,8,2),(1,2,9,1),(2,1,NULL::integer,1)) b(k,g,v,s)'
                        duplicates='(VALUES (1,7),(1,8),(1,8),(1,9),(2,NULL::integer)) b(k,v)'
                        peers='(VALUES (1,7,1),(1,8,1),(1,9,2),(2,NULL::integer,1)) b(k,v,s)'
                        tie=f'SELECT b.v FROM {peers} WHERE b.k=a.k ORDER BY b.s OFFSET $2 ROWS FETCH FIRST $1 ROWS WITH TIES'
                        variants=[
                            ('distinct',f'SELECT a.k,9 IN(SELECT DISTINCT b.v FROM {duplicates} WHERE b.k=a.k ORDER BY b.v LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                            ('distincton',f'SELECT a.k,9 IN(SELECT DISTINCT ON(b.g) b.v FROM {grouped} WHERE b.k=a.k ORDER BY b.g,b.s DESC LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                            ('groups',f'SELECT a.k,9 IN(SELECT MAX(b.v) FROM {grouped} WHERE b.k=a.k GROUP BY b.g HAVING COUNT(*)>0 ORDER BY COUNT(*) DESC,b.g LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                            ('ties',f'SELECT a.k,7 IN({tie}),8 IN({tie}) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                            ('rollup',f'SELECT a.k,GROUPING(a.k),8 IN(SELECT b.v FROM {rhs} WHERE b.k=COALESCE(a.k,1) ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k','bigint,bigint'),
                            ('control',f'SELECT a.k,7 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT COALESCE($1,1) OFFSET COALESCE($2,0)) FROM {lhs} ORDER BY a.k','integer,smallint'),
                        ]
                        for name,body,types in variants:
                            sql=f'PREPARE slice_{name}({types}) AS '+body;query(sql);oracle(sql)
                            for arguments in ['1,1','0,1','NULL,NULL']:check(f'EXECUTE slice_{name}({arguments})')
                            query('DEALLOCATE slice_'+name);oracle('DEALLOCATE slice_'+name)
                    for name,body,arguments in [
                        ('empty',f'SELECT (SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} WHERE a.k<0','-1,-1'),
                        ('case',f'SELECT CASE WHEN a.k>0 THEN 7 ELSE (SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) END FROM {lhs} ORDER BY a.k','-1,-1'),
                        ('prefix',f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k DESC LIMIT 1','2,0'),
                    ]:
                        if args.case=='parameter-prefix' and name!='prefix':continue
                        if name=='prefix':(root/('parameter-prefix-'+mode+'.bound')).write_text(query('SELECT pg_catalog.lemo_compile('+literal(body.replace('$1','2').replace('$2','0'))+')')[0][0])
                        sql=f'PREPARE slice_{name}(bigint,bigint) AS '+body;query(sql);oracle(sql);check(f'EXECUTE slice_{name}({arguments})');query('DEALLOCATE slice_'+name);oracle('DEALLOCATE slice_'+name)
                query('SET plan_cache_mode=auto');oracle('SET plan_cache_mode=auto')
                if args.case in ('parameter-acl','parameter-slice'):
                    precise='(VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10),1),(1,1234567890123456789012345678.1234567891::numeric(38,10),2),(2,NULL::numeric(38,10),1)) b(k,v,s)'
                    exact=f'SELECT a.k,(SELECT b.v FROM {precise} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2)=1234567890123456789012345678.1234567890::numeric(38,10) FROM {lhs} ORDER BY a.k'
                    query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
                    query('PREPARE exact_slice(bigint,bigint) AS '+exact);oracle('PREPARE exact_slice(bigint,bigint) AS '+exact)
                    for arguments in ['1,0','1,1','0,1']:check('EXECUTE exact_slice('+arguments+')')
                    query('DEALLOCATE exact_slice');oracle('DEALLOCATE exact_slice')
                    body='SELECT a.id,(SELECT b.amount FROM business.items b WHERE b.id=a.id ORDER BY b.amount LIMIT $1 OFFSET $2) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    oracle('PREPARE reader_slice(bigint,bigint) AS '+body.replace('business.items','items'))
                    query('CREATE ROLE lemo_reader; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(id,amount) ON business.items TO lemo_reader; SET ROLE lemo_reader; SET plan_cache_mode=force_generic_plan')
                    query('PREPARE reader_slice(bigint,bigint) AS '+body);check('EXECUTE reader_slice(1,0)')
                    query('RESET ROLE; REVOKE SELECT(amount) ON business.items FROM lemo_reader; SET ROLE lemo_reader')
                    rows,errors,_,_=client.query('EXECUTE reader_slice(0,1)');assert errors and errors[0]['C']=='42501',(rows,errors)
                    errors_checked.append({'sql':'EXECUTE reader_slice(0,1)','cpp':'42501','kind':'cached source column revoke'})
                    query('RESET ROLE; SET plan_cache_mode=auto')
                (root/'parameter-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':errors_checked},indent=2)+'\n')
                print('PASS parameter slice '+str(len(evidence))+' PG results and '+str(len(errors_checked))+' error checks',flush=True);return
            if args.case=='global-aggregate-slice':
                rhs='(VALUES (1,7),(1,8),(2,NULL::integer)) b(k,v)'
                lhs='(VALUES (1,2),(2,NULL::integer),(3,0),(NULL::integer,0)) a(k,v)'
                for clause in ['LIMIT 1','LIMIT 0','LIMIT 2 OFFSET 1','LIMIT ALL OFFSET NULL','OFFSET 1','ORDER BY COUNT(*) FETCH FIRST 1 ROW WITH TIES']:
                    check(f'SELECT a.k,(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k {clause}),(SELECT MIN(b.v) FROM {rhs} WHERE b.k=a.k {clause}) FROM {lhs} ORDER BY a.k NULLS FIRST')
                    for operation in ['IN','NOT IN']:
                        check(f'SELECT a.k,a.v,a.v {operation}(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k HAVING COUNT(*)=0 {clause}) FROM {lhs} ORDER BY a.k NULLS FIRST')
                    check(f'SELECT a.k,EXISTS(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k {clause}) FROM {lhs} GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k NULLS FIRST')
                gates=[]
                for value in ['SUM(b.v)','MIN(b.v/0)']:
                    sql=f'SELECT a.k,(SELECT {value} FROM {rhs} WHERE b.k=a.k LIMIT 0) FROM {lhs}'
                    rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='0A000',(sql,rows,errors)
                    gates.append({'sql':sql,'error':errors[0]['C']})
                (root/'global-aggregate-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
                print('PASS global aggregate slice '+str(len(evidence))+' PG results and '+str(len(gates))+' gates',flush=True);return
            if args.case=='correlated-slice':
                rhs='(VALUES (1,1,7,1),(1,1,8,2),(1,1,8,2),(1,2,9,3),(2,1,NULL::integer,1),(2,1,9,2),(3,1,7,1),(3,2,8,1)) b(k,g,v,s)'
                lhs='(VALUES (1,7),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
                check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                for clause in ['LIMIT 2 OFFSET 1','OFFSET 2','LIMIT ALL OFFSET 1','FETCH FIRST 2 ROWS WITH TIES','OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES','OFFSET 1 ROW FETCH FIRST 0 ROWS WITH TIES']:
                    check(f'SELECT a.k,a.v,a.v IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v {clause}) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT DISTINCT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.v LIMIT 1 OFFSET 2) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC,b.v DESC LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g ORDER BY COUNT(*) DESC,b.g DESC LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,(SELECT b.v FROM rhs b WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,GROUPING(a.k,a.v),a.v IN(SELECT b.v FROM {rhs} WHERE b.k=COALESCE(a.k,1) ORDER BY b.s,b.v LIMIT 2 OFFSET 1) FROM {lhs} GROUP BY ROLLUP(a.k,a.v) ORDER BY GROUPING(a.k,a.v),a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,a.v IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 9223372036854775807 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 9223372036854775807 OFFSET 9223372036854775807) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 2 OFFSET 1) FROM {lhs} ORDER BY a.k DESC NULLS LAST,a.v LIMIT 1')
                check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 0 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                peers='(VALUES (1,7),(1,8),(2,7)) a(k,v)'
                check(f'SELECT a.k,a.v,a.v IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s FETCH FIRST 2 ROWS WITH TIES) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check('SELECT a.k,a.v,a.v IN(SELECT b.v FROM (VALUES (1,7,1),(1,8,1),(2,9,1)) b(k,v,s) WHERE b.k=a.k ORDER BY b.s FETCH FIRST 1 ROW WITH TIES) FROM '+peers+' ORDER BY a.k,a.v')
                for function in ['ROW_NUMBER','RANK']:
                    numbered=f'(SELECT k,g,v,s,{function}() OVER(PARTITION BY k ORDER BY v DESC NULLS FIRST,s DESC) AS seq FROM {rhs}) b'
                    check(f'SELECT a.k,a.v,(SELECT b.seq FROM {numbered} WHERE b.k=a.k ORDER BY b.s,b.v,b.seq LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                precise='(VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10),1),(1,1234567890123456789012345678.1234567891::numeric(38,10),2),(2,NULL::numeric(38,10),1)) b(k,v,s)'
                check(f'SELECT a.k,(SELECT b.v FROM {precise} WHERE b.k=a.k ORDER BY b.s LIMIT 1 OFFSET 1)=1234567890123456789012345678.1234567890::numeric(38,10) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k')
                check(f'SELECT a.k,a.v IN(SELECT b.v FROM {precise} WHERE b.k=a.k ORDER BY b.s LIMIT 1 OFFSET 1) FROM (VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10)),(1,1234567890123456789012345678.1234567891::numeric(38,10)),(2,NULL::numeric(38,10))) a(k,v) GROUP BY a.k,a.v ORDER BY a.k,a.v NULLS FIRST')
                failures=[]
                for clause in ['LIMIT 2 OFFSET 1','OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES']:
                    sql=f'SELECT (SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s {clause}) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST'
                    rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
                    assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                query('CREATE ROLE lemo_slice_reader; GRANT USAGE ON SCHEMA business TO lemo_slice_reader; GRANT SELECT(id,amount) ON business.items TO lemo_slice_reader')
                query('CREATE FUNCTION business.slice_key(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS '+literal('SELECT $1')+'; REVOKE EXECUTE ON FUNCTION business.slice_key(integer) FROM PUBLIC; SET ROLE lemo_slice_reader')
                acl=[]
                for sql in [
                    'SELECT a.k,(SELECT b.amount FROM business.items b WHERE b.id=a.k ORDER BY b.label LIMIT 0 OFFSET 1) FROM (VALUES (1),(2)) a(k)',
                    'SELECT a.k,(SELECT business.slice_key(b.id) FROM business.items b WHERE b.id=a.k ORDER BY b.id LIMIT 0 OFFSET 1) FROM (VALUES (1),(2)) a(k)',
                ]:
                    rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='42501',(sql,rows,errors)
                    acl.append({'sql':sql,'error':errors[0]['C']})
                query('RESET ROLE')
                (root/'correlated-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'acl':acl},indent=2)+'\n')
                print('PASS correlated slice '+str(len(evidence))+' PG results and '+str(len(failures))+' cardinality errors and '+str(len(acl))+' ACL rejections',flush=True);return
            if args.case=='correlated-top-one':
                rhs='(VALUES (1,1,7,1),(1,1,8,2),(1,1,8,2),(2,1,NULL::integer,1),(2,1,9,2),(3,1,7,1),(3,2,8,1)) b(k,g,v,s)'
                lhs='(VALUES (1,7),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
                for order in ['b.s ASC,b.v ASC','b.s DESC,b.v DESC']:
                    check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY {order} LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                for operation in ['IN','NOT IN','< ANY','>= ALL']:
                    check(f'SELECT a.k,a.v,a.v {operation}(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                for offset in ['OFFSET 0','OFFSET NULL']:
                    check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1 {offset}) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT DISTINCT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.v DESC NULLS FIRST LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,(SELECT MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g HAVING COUNT(*)>0 ORDER BY COUNT(*) DESC,b.g DESC LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,(SELECT b.v FROM rhs b WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,GROUPING(a.k,a.v),(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1) FROM {lhs} GROUP BY ROLLUP(a.k,a.v) ORDER BY GROUPING(a.k,a.v),a.k NULLS FIRST,a.v NULLS FIRST')
                gates=[]
                for body in [
                    f'SELECT b.v/0 FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT 1',
                    f'SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s/0 LIMIT 1',
                ]:
                    sql=f'SELECT ( {body} ) FROM {lhs}'
                    rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='0A000',(sql,rows,errors)
                    gates.append({'sql':sql,'error':errors[0]['C']})
                (root/'correlated-top-one-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
                print('PASS correlated LIMIT 1 '+str(len(evidence))+' PG results and '+str(len(gates))+' gates',flush=True);return
            if args.case=='postgroup-quantified':
                rhs='(VALUES (1,1,7,1),(1,1,8,2),(2,1,NULL::integer,1),(3,1,7,1),(3,2,8,1)) b(k,g,v,s)'
                lhs='(VALUES (1,7),(1,7),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
                for relation in [f'SELECT b.v FROM {rhs} WHERE b.k=a.k',f'SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC',f'SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.s ORDER BY b.g,b.s DESC']:
                    for operation in ['IN','NOT IN','< ANY','>= ALL']:
                        check(f'SELECT a.k,a.v,a.v {operation}({relation}) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                for key in ['a.k','COALESCE(a.k,1)']:
                    check(f'SELECT a.k,a.v,GROUPING(a.k,a.v),a.v IN(SELECT b.v FROM {rhs} WHERE b.k={key}) FROM {lhs} GROUP BY ROLLUP(a.k,a.v) ORDER BY GROUPING(a.k,a.v),a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v FROM {lhs} GROUP BY a.k,a.v HAVING a.v NOT IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                counts='(VALUES (1,2),(1,8),(2,NULL::integer),(3,1)) b(k,v)'
                check(f'SELECT a.k,a.v,COUNT(*),COUNT(*) IN(SELECT b.v FROM {counts} WHERE b.k=a.k) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'SELECT a.k,a.v,COUNT(*) FROM {lhs} GROUP BY a.k,a.v HAVING COUNT(*) IN(SELECT b.v FROM {counts} WHERE b.k=a.k) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,a.v IN(SELECT DISTINCT ON(b.g) b.v FROM rhs b WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                for value in ['MIN(a.v)','MAX(a.v)','COUNT(*) FILTER(WHERE a.v IS NULL)']:
                    check(f'SELECT a.k,a.v,{value} IN(SELECT b.v FROM {counts} WHERE b.k=a.k) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check('SELECT a.k,COUNT(*),COUNT(*) IN(SELECT b.v FROM (VALUES (1,0),(1,7)) b(k,v) WHERE b.k=COALESCE(a.k,1)) FROM (VALUES (1),(2)) a(k) WHERE a.k<0 GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k')
                (root/'postgroup-quantified-acceptance.json').write_text(json.dumps({'queries':evidence},indent=2)+'\n')
                print('PASS postgroup quantified '+str(len(evidence))+' PG results',flush=True);return
            if args.case=='grouped-distinct':
                rhs='(VALUES (1,1,1,7),(1,1,1,8),(1,1,2,9),(2,1,1,NULL::integer),(2,1,1,NULL::integer),(3,1,1,7),(3,2,1,8)) b(k,g,h,v)'
                lhs='(VALUES (1),(2),(4),(NULL::integer)) a(k)'
                for order in ['ASC','DESC']:
                    check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,COUNT(*) {order},b.h) FROM {lhs} ORDER BY a.k NULLS FIRST')
                lhs='(VALUES (1,8),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
                for operation in ['IN','NOT IN','< ANY','>= ALL']:
                    check(f'SELECT a.k,a.v,a.v {operation}(SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h HAVING COUNT(*)>0 ORDER BY b.g,COUNT(*) DESC,b.h) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                lhs='(VALUES (1),(2),(4),(NULL::integer)) a(k)'
                check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) b.h FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,b.h DESC) FROM {lhs} ORDER BY a.k NULLS FIRST')
                check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) COUNT(*) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h HAVING COUNT(*)>1 ORDER BY b.g,b.h) FROM {lhs} ORDER BY a.k NULLS FIRST')
                check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,COUNT(*) DESC,b.h) FROM {lhs} GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k NULLS FIRST')
                check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,(SELECT DISTINCT ON(b.g) MAX(b.v) FROM rhs b WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,COUNT(*) DESC,b.h) FROM {lhs} ORDER BY a.k NULLS FIRST')
                sql=f'SELECT (SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,b.h) FROM (VALUES (1),(3)) a(k) ORDER BY a.k'
                rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
                assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,pg_errors)
                (root/'grouped-distinct-acceptance.json').write_text(json.dumps({'queries':evidence,'cardinality_error':sql},indent=2)+'\n')
                print('PASS grouped DISTINCT ON '+str(len(evidence))+' PG results and cardinality error',flush=True);return
            if args.case=='mixed-distinct':
                for inner,outer in [('smallint','integer'),('integer','smallint'),('integer','bigint'),('bigint','integer'),('numeric(38,2)','bigint'),('bigint','numeric(38,2)')]:
                    rhs=f'(VALUES (1::{inner},1,7,1),(1::{inner},1,8,2),(2::{inner},1,NULL::integer,1)) b(k,g,v,s)'
                    lhs=f'(VALUES (1::{outer}),(2::{outer}),(3::{outer}),(NULL::{outer})) a(k)'
                    check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k NULLS FIRST')
                    check(f'SELECT a.k,7 IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE a.k=b.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k NULLS FIRST')
                rhs="(VALUES ('-9223372036854775808'::bigint,1,7,1),('-9223372036854775808'::bigint,1,8,2),('-9223372036854775807'::bigint,1,9,1)) b(k,g,v,s)"
                lhs='(VALUES (-9223372036854775808.00::numeric(38,2)),(-9223372036854775807.00::numeric(38,2)),(-9223372036854775807.01::numeric(38,2))) a(k)'
                check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k')
                check(f'SELECT a.k,8=ANY(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE a.k=b.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k')
                for value,kind in [('-32768','smallint'),('32767','smallint'),('-2147483648','integer'),('2147483647','integer')]:
                    check(f"SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (CAST('{value}'::bigint AS {kind}),1,7,1),(CAST('{value}'::bigint AS {kind}),1,8,2)) b(k,g,v,s) WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM (VALUES ('{value}'::bigint),(NULL::bigint)) a(k) ORDER BY a.k NULLS FIRST")
                gates=[]
                for sql,code in [
                    ('SELECT (SELECT DISTINCT ON(b.g) b.v FROM (VALUES (2147483648::bigint,1,7),(2::bigint,1,8)) b(k,g,v) WHERE b.k::integer=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k)','0A000'),
                    ('SELECT (SELECT DISTINCT ON(b.g) b.v FROM (VALUES (32768::smallint,1,7),(2::smallint,1,8)) b(k,g,v) WHERE b.k=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k)','22003'),
                ]:
                    rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']==code,(sql,rows,errors)
                    if code=='22003':
                        _,pg_errors,_,_=oracle_client.query(sql);assert pg_errors and pg_errors[0]['C']==code,(sql,pg_errors)
                    gates.append({'sql':sql,'error':errors[0]['C']})
                (root/'mixed-distinct-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
                print('PASS mixed DISTINCT ON '+str(len(evidence))+' PG results and '+str(len(gates))+' narrowing/error boundaries',flush=True);return
            if args.case=='distinct-quantified':
                rhs='(VALUES (1,1,1,1),(1,1,2,2),(2,1,NULL::integer,1),(2,1,7,2),(3,1,NULL::integer,1),(3,1,7,2),(3,2,8,1)) b(k,g,v,s)'
                lhs='(VALUES (1,1),(1,2),(2,7),(3,8),(4,9),(NULL::integer,1),(1,NULL::integer)) a(k,v)'
                for order in ['ASC','DESC']:
                    for operation in ['= ANY','<> ALL','< ANY','>= ALL','IN','NOT IN']:
                        check(f'SELECT a.k,a.v,a.v {operation}(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s {order}) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,a.v IN(SELECT DISTINCT ON(b.g) b.v FROM rhs b WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                gates=[]
                for sql in [
                    f'SELECT a.v IN(SELECT DISTINCT ON(b.g) b.v/0 FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s) FROM {lhs}',
                    f'SELECT a.v IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k::real=a.k ORDER BY b.g,b.s) FROM {lhs}',
                ]:
                    rows,errors,_,_=client.query(sql)
                    assert errors and errors[0]['C']=='0A000',(sql,rows,errors)
                    gates.append({'sql':sql,'error':errors[0]['C']})
                check(f'SELECT a.k,a.v,a.v IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                (root/'distinct-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
                print('PASS DISTINCT ON quantified '+str(len(evidence))+' PG results and '+str(len(gates))+' gates',flush=True);return
            if args.case in ('distinct-scalar','distinct-scalar-audit'):
                for sql in [
                    'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.id=a.id ORDER BY b.active,b.amount DESC) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.active,b.id DESC) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.active,b.id ASC) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.id=a.id AND b.id<2 ORDER BY b.active,b.id DESC) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                    'WITH rhs AS (SELECT id,active,amount FROM business.items) SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM rhs b WHERE b.active=a.active ORDER BY b.active,b.id DESC) FROM rhs a ORDER BY a.id',
                    'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (1,1,CAST(NULL AS INTEGER),1),(1,1,7,2),(2,1,8,1)) b(k,g,v,s) WHERE b.k=a.k ORDER BY b.g,b.s) FROM (VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k) ORDER BY a.k NULLS FIRST',
                    'WITH rhs AS MATERIALIZED (SELECT id,active,amount FROM business.items) SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM rhs b WHERE b.active=a.active ORDER BY b.active,b.id DESC) FROM rhs a ORDER BY a.id',
                    'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (1,1,1,7,2),(1,1,1,8,1),(1,2,1,9,1)) b(k,j,g,v,s) WHERE b.k=a.k AND b.j=a.j ORDER BY b.g,b.s) FROM (VALUES (1,1),(1,2),(2,1)) a(k,j) ORDER BY a.k,a.j',
                    'SELECT CASE WHEN a.id<0 THEN (SELECT DISTINCT ON(b.label) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.label,b.id DESC) ELSE NULL END FROM business.items a ORDER BY a.id',
                ]:check(sql)
                failures=[]
                for sql in [
                    'SELECT a.id,(SELECT DISTINCT ON(b.label) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.label,b.id DESC) FROM business.items a ORDER BY a.id',
                    'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (1,1,7),(1,2,7),(2,1,NULL::integer),(2,2,NULL::integer)) b(k,g,v) WHERE b.k=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k) ORDER BY a.k',
                    'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (2,1,NULL::integer),(2,2,NULL::integer)) b(k,g,v) WHERE b.k=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k) ORDER BY a.k',
                ]:
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                (root/'distinct-scalar-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
                print('PASS ordered DISTINCT ON scalar '+str(len(evidence))+' PG results and '+str(len(failures))+' cardinality errors',flush=True);return
            if args.case=='mixed-numeric-quantified':
                right='(VALUES (1,1,1.5::numeric(20,2)),(1,2,NULL::numeric(20,2)),(2,1,2.0::numeric(20,2))) b(k,g,v)'
                left='(VALUES (1,1),(1,2),(2,2),(3,3),(3,CAST(NULL AS INTEGER))) a(k,v)'
                for operation in ['=ANY','<ANY','>=ALL','<>ALL']:
                    check('SELECT a.k,a.v,a.v '+operation+'(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g) FROM '+left+' ORDER BY a.k,a.v NULLS FIRST')
                check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k) FROM '+left+' ORDER BY a.k,a.v NULLS FIRST')
                check('SELECT a.k,a.v IN(SELECT b.v FROM '+right+' WHERE b.k=a.k) FROM '+left+' ORDER BY a.k,a.v NULLS FIRST')
                check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g) FROM '+left+' GROUP BY a.k,a.v ORDER BY a.k,a.v NULLS FIRST')
                check('SELECT a.k,(SELECT MAX(b.v) FROM (VALUES (1::numeric(20,2),1.5::numeric(20,2)),(2::numeric(20,2),2.0::numeric(20,2))) b(k,v) WHERE b.k=a.k) FROM (VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k) ORDER BY a.k NULLS FIRST')
                for kind,edge in [('smallint',-32768),('bigint',-9223372036854775808)]:
                    check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,CAST('+str(edge)+'.00 AS numeric(38,2))),(1,2,NULL::numeric(38,2))) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,CAST('+str(edge)+' AS '+kind+')),(1,CAST('+str(edge+1)+' AS '+kind+')),(2,NULL::'+kind+')) a(k,v) ORDER BY a.k,a.v NULLS FIRST')
                check('SELECT k FROM (VALUES (1),(1),(CAST(NULL AS INTEGER))) s(k) GROUP BY k ORDER BY k NULLS FIRST')
                check('SELECT 1 FROM business.items WHERE id<2 GROUP BY 1')
                check('SELECT 1 FROM business.items WHERE id<0 GROUP BY 1')
                sql='SELECT a.k,a.k=ANY(SELECT MAX(b.v) FROM (VALUES (2147483648::bigint,1),(2::bigint,2)) b(k,v) WHERE CAST(b.k AS INTEGER)=a.k GROUP BY b.v) FROM (VALUES (1),(2)) a(k)'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                (root/'mixed-numeric-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'narrowing_gate':sql},indent=2)+'\n')
                print('PASS mixed integer/DECIMAL quantified '+str(len(evidence))+' PG results',flush=True);return
            if args.case=='grouped-quantified':
                for operation in ['=ANY','<>ANY','<ANY','>=ALL','=ALL','<>ALL']:
                    check('SELECT a.id,a.id '+operation+'(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active GROUP BY b.label) FROM business.items a ORDER BY a.id')
                right='(VALUES (1,1,1),(1,1,1),(1,2,3),(1,3,CAST(NULL AS INTEGER)),(2,1,CAST(NULL AS INTEGER)),(2,1,CAST(NULL AS INTEGER)),(9,1,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1,1)) b(k,g,v)'
                left='(VALUES (1,1),(1,2),(2,2),(3,3),(3,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) a(k,v)'
                for having in ['', ' HAVING COUNT(*)>1']:
                    check('SELECT a.k,a.v,a.v=ANY(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g'+having+'),a.v<ALL(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g'+having+') FROM '+left+' ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check('SELECT a.id,a.id=ANY(SELECT COUNT(*) FROM business.items b WHERE b.active=a.active GROUP BY b.active,b.label) FROM business.items a ORDER BY a.id')
                check('SELECT a.active,GROUPING(a.active),COUNT(*),1=ANY(SELECT COUNT(*) FROM business.items b WHERE b.active=a.active GROUP BY b.label),1=ALL(SELECT COUNT(*) FROM business.items b WHERE b.active=a.active GROUP BY b.label) FROM business.items a GROUP BY ROLLUP(a.active) ORDER BY GROUPING(a.active),a.active NULLS FIRST')
                check('SELECT a.id FROM business.items a WHERE a.id IN(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active GROUP BY b.label) ORDER BY a.id')
                check('SELECT a.k,a.g,1=ANY(SELECT COUNT(*) FROM '+right+' WHERE b.k=a.k AND b.g=a.g GROUP BY b.v) FROM (VALUES (1,1),(1,2),(1,3),(2,1),(3,1),(CAST(NULL AS INTEGER),1)) a(k,g) ORDER BY a.k NULLS FIRST,a.g')
                check('SELECT a.k,GROUPING(a.k),2=ANY(SELECT COUNT(*) FROM (VALUES (CAST(NULL AS INTEGER),1),(0,1),(1,1)) b(k,g) WHERE COALESCE(b.k,0)=COALESCE(a.k,0) GROUP BY b.g) FROM (VALUES (1),(CAST(NULL AS INTEGER))) a(k) GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k NULLS FIRST')
                check("SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,'alpha'::text),(1,2,NULL::text),(2,1,NULL::text)) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,'alpha'::text),(1,'beta'::text),(2,NULL::text),(3,NULL::text)) a(k,v) ORDER BY a.k,a.v NULLS FIRST")
                check("SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,9999999999999999999999999999.9999999999::numeric(38,10)),(1,2,NULL::numeric(38,10)),(2,1,NULL::numeric(38,10))) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,9999999999999999999999999999.9999999999::numeric(38,10)),(1,9999999999999999999999999999.9999999990::numeric(38,10)),(2,NULL::numeric(38,10)),(3,NULL::numeric(38,10))) a(k,v) ORDER BY a.k,a.v NULLS FIRST")
                check('SELECT a.active,COUNT(*) FILTER(WHERE a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active GROUP BY b.label)),COUNT(*)=ANY(SELECT b.id FROM business.items b WHERE b.id<5) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST')
                sql='SELECT a.id,a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.id<a.id GROUP BY b.label) FROM business.items a ORDER BY a.id'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                non_equality=sql
                sql='SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,1.25::numeric(2,1))) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,1.0::numeric(2,1)),(2,1.0::numeric(2,1))) a(k,v)'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                (root/'grouped-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'non_equality_gate':non_equality,'rounding_cast_gate':sql},indent=2)+'\n')
                print('PASS grouped quantified '+str(len(evidence))+' PG results and two unsupported boundaries',flush=True);return
            if args.case in ('aggregate-quantified', 'aggregate-operand-quantified'):
                # MARK preserves the one-row global aggregate probe. Compare
                # NULL, duplicates, empty candidates and empty aggregate input
                # against the independent PostgreSQL oracle.
                for predicate in ('id < 4', 'id < 0'):
                    for candidates in (
                        'SELECT n FROM (VALUES (4::bigint),(NULL::bigint),(4::bigint)) v(n)',
                        'SELECT n FROM (VALUES (5::bigint),(NULL::bigint)) v(n)',
                        'SELECT n FROM (VALUES (5::bigint)) v(n)',
                        'SELECT n FROM (VALUES (NULL::bigint)) v(n)',
                        'SELECT n FROM (VALUES (4::bigint)) v(n) WHERE false',
                    ):
                        check('SELECT count(*) = ANY(' + candidates + '),count(*) < ALL(' + candidates +
                              ') FROM business.items WHERE ' + predicate)
                if args.case=='aggregate-operand-quantified':
                    (root/'aggregate-operand-quantified-acceptance.json').write_text(
                        json.dumps({'queries':evidence},indent=2)+'\n')
                    print('PASS aggregate operands with quantified subqueries',flush=True)
                    return
                for operation in ['=ANY','<>ANY','<ANY','>=ALL','=ALL','<>ALL']:
                    check('SELECT a.id,a.id '+operation+'(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id')
                for aggregate in ['COUNT(*)','MIN(b.id)','MAX(b.id)']:
                    check('SELECT a.id,a.id=ANY(SELECT '+aggregate+' FROM business.items b WHERE b.active=a.active AND b.id<2),a.id<ALL(SELECT '+aggregate+' FROM business.items b WHERE b.active=a.active AND b.id<2) FROM business.items a ORDER BY a.id')
                check('SELECT a.id,a.id IN(SELECT MAX(b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id')
                check('SELECT a.id FROM business.items a WHERE a.id<ALL(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active) ORDER BY a.id')
                check('SELECT a.k,a.v=ANY(SELECT COUNT(*) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k),a.v<ALL(SELECT MAX(b.v) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k) FROM (VALUES (1,1),(2,2),(3,3),(3,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) a(k,v) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                for having in ['COUNT(*)>0','COUNT(*)=0','COUNT(*)>1']:
                    check('SELECT a.id,a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active HAVING '+having+'),a.id<ALL(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active HAVING '+having+') FROM business.items a ORDER BY a.id')
                    check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k HAVING '+having+'),a.v<ALL(SELECT MAX(b.v) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k HAVING '+having+') FROM (VALUES (1,1),(2,2),(3,3),(3,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) a(k,v) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check('SELECT a.id,GROUPING(a.id),a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.id=a.id HAVING COUNT(*)>0),a.id>=ALL(SELECT MAX(b.id) FROM business.items b WHERE b.id=a.id HAVING COUNT(*)>0) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id')
                (root/'aggregate-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'ungrouped aggregate zero/one row; EXISTS presence distinguishes HAVING removal from NULL'},indent=2)+'\n')
                print('PASS aggregate quantified '+str(len(evidence))+' PG results including HAVING',flush=True);return
            if args.case=='simple-case-nested':
                for sql in [
                    'SELECT a.id,(SELECT CASE b.id WHEN 0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.id=b.id) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.id=b.id) WHEN 0 THEN CAST(NULL AS INTEGER) ELSE b.id END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.id=b.id AND c.id<0) WHEN NULL THEN (SELECT c.amount FROM business.items c WHERE c.active=b.active) ELSE CAST(7 AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT CASE b.id WHEN b.id THEN b.id WHEN (SELECT c.id FROM business.items c WHERE c.active=b.active) THEN 0 ELSE -1 END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT CASE b.id WHEN 0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.active=b.active) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1',
                    'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.id=b.id) WHEN 0 THEN CAST(NULL AS INTEGER) ELSE b.id END FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                ]:check(sql)
                failures=[]
                for sql in [
                    'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.active=b.active) WHEN 0 THEN 0 ELSE 1 END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT CASE b.id WHEN (SELECT c.id FROM business.items c WHERE c.active=b.active) THEN 0 ELSE 1 END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT CASE b.id WHEN 0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.active=b.active) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                ]:
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                (root/'simple-case-nested-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
                print('PASS simple CASE nested scalar '+str(len(evidence))+' PG results and three errors',flush=True);return
            if args.case=='conditional-nested-cardinality':
                for sql in [
                    'SELECT a.id,(SELECT CASE WHEN b.id<2 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.active=b.active) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT CASE WHEN b.id=0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.id=b.id) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id),(SELECT c.amount FROM business.items c WHERE c.active=b.active)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<0),(SELECT c.amount FROM business.items c WHERE c.id=b.id)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT (b.id<2 AND (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0) FROM business.items b WHERE b.id=a.id) FROM business.items a WHERE a.id>=2 ORDER BY a.id',
                    'SELECT a.id,(SELECT (b.id>=1 OR (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id),(SELECT c.amount FROM business.items c WHERE c.active=b.active)) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                    'SELECT a.id,(SELECT CASE WHEN (SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<0) IS NULL THEN (SELECT c.amount FROM business.items c WHERE c.id=b.id) ELSE CAST(NULL AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT (CAST(NULL AS BOOLEAN) AND (SELECT c.amount FROM business.items c WHERE c.id=b.id)>1000) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                ]:check(sql)
                failures=[]
                for sql in [
                    'SELECT a.id,(SELECT CASE WHEN b.id>=1 THEN (SELECT c.amount FROM business.items c WHERE c.active=b.active) ELSE CAST(NULL AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<0),(SELECT c.amount FROM business.items c WHERE c.active=b.active)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT CASE WHEN (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0 THEN CAST(NULL AS BIGINT) ELSE CAST(NULL AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT (CAST(NULL AS BOOLEAN) AND (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                ]:
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                (root/'conditional-nested-cardinality-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
                print('PASS conditional nested scalar '+str(len(evidence))+' PG results and '+str(len(failures))+' errors',flush=True);return
            if args.case=='grouped-nested-cardinality':
                for sql in [
                    'SELECT a.id,COUNT(*),(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id',
                    'SELECT a.id,GROUPING(a.id),(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id AND b.id<3) FROM business.items a GROUP BY a.id ORDER BY a.id',
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id LIMIT 1',
                    'SELECT a.k,COUNT(*),(SELECT (SELECT c.v FROM (VALUES (1,CAST(NULL AS INTEGER)),(2,7)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2)) b(k) WHERE b.k=a.k) FROM (VALUES (1),(1),(2),(3),(CAST(NULL AS INTEGER))) a(k) GROUP BY a.k ORDER BY a.k NULLS FIRST',
                    'SELECT a.id,COUNT(*) FROM business.items a GROUP BY a.id HAVING (SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id)>10 ORDER BY a.id',
                ]:check(sql)
                sql='SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id LIMIT 2'
                rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                (root/'grouped-nested-cardinality-acceptance.json').write_text(json.dumps({'queries':evidence,'error':{'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']}},indent=2)+'\n')
                print('PASS grouped nested scalar '+str(len(evidence))+' PG results and cardinality error',flush=True);return
            if args.case in ('partition-window-prefix','implicit-partition-prefix'):
                for sql in [
                    'SELECT active,id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 1',
                    'SELECT active,id,NTILE(CASE WHEN id=22 THEN 0 ELSE 2 END) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 2',
                    'SELECT active,id,SUM(CAST(100.0/(22-id) AS INTEGER)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY active NULLS LAST,id LIMIT 10',
                    'SELECT active,id,v FROM (SELECT active,id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) v FROM business.items) s WHERE id>=3 ORDER BY active NULLS LAST,id LIMIT 2 OFFSET 1',
                    'SELECT active,id,v FROM (SELECT active,id,COUNT(CAST(100.0/(22-id) AS INTEGER)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=3 ORDER BY active NULLS LAST,id LIMIT 10',
                    'SELECT active,id,FIRST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY active NULLS LAST,id LIMIT 2',
                    'SELECT active,id,COUNT(*) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 2',
                    'SELECT active,label,id,NTILE(CASE WHEN id=22 THEN 0 ELSE 2 END) OVER(PARTITION BY active,label ORDER BY id) FROM business.items ORDER BY active NULLS LAST,label NULLS LAST,id LIMIT 2',
                ]:
                    if args.case=='implicit-partition-prefix':sql=sql.replace(' ORDER BY active NULLS LAST,id LIMIT',' LIMIT').replace(' ORDER BY active NULLS LAST,label NULLS LAST,id LIMIT',' LIMIT')
                    check(sql)
                failures=[]
                for sql,state in [
                    ('SELECT active,id,LAG(id,CAST(100.0/(id-1) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 1','22012'),
                    ('SELECT active,id,NTILE(CASE WHEN id=1 THEN 0 ELSE 2 END) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 1','22014'),
                ]:
                    if args.case=='implicit-partition-prefix':sql=sql.replace(' ORDER BY active NULLS LAST,id LIMIT',' LIMIT')
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and pg_errors and pg_errors[0]['C']==state,(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                    if state == '22014':
                        recovery_sql = sql.replace('THEN 0 ELSE 2', 'THEN 1 ELSE 2')
                        assert recovery_sql != sql
                        check(recovery_sql)
                sql='SELECT active,id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS FIRST,id LIMIT 1'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                (root/(args.case+'-acceptance.json')).write_text(json.dumps({'queries':evidence,'errors':failures,'different_partition_order_gate':sql},indent=2)+'\n')
                print('PASS partition window prefix '+str(len(evidence))+' PG results, two errors and incompatible order gate',flush=True);return
            if args.case=='filtered-window-aggregate':
                for sql in [
                    'SELECT id,v FROM (SELECT id,NTILE(CASE WHEN id=22 THEN 0 ELSE CAST(NULL AS INTEGER) END) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,NTILE(CASE WHEN id=0 THEN 2 ELSE CAST(100.0/(id-id) AS INTEGER) END) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,v FROM (SELECT id,SUM(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,COUNT(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,v FROM (SELECT id,SUM(CAST(100.0/(22-id) AS INTEGER)) FILTER(WHERE active) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,COUNT(MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2',
                ]:check(sql)
                failures=[]
                for sql,state in [
                    ('SELECT id,v FROM (SELECT id,NTILE(CASE WHEN id=0 THEN 0 ELSE 2 END) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1','22014'),
                    ('SELECT id,v FROM (SELECT id,SUM(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1','22012'),
                    ('SELECT id,v FROM (SELECT id,SUM(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1','22012'),
                ]:
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and pg_errors and pg_errors[0]['C']==state,(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                (root/'filtered-window-aggregate-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
                print('PASS filtered NTILE and aggregate '+str(len(evidence))+' PG results and three errors',flush=True);return
            if args.case=='filtered-window-prefix':
                for sql in [
                    'SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1',
                    'SELECT id,v FROM (SELECT id,LEAD(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,v FROM (SELECT id,FIRST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) s WHERE id>=2 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,LAST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=2 ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,v FROM (SELECT id,NTH_VALUE(id,CASE WHEN id=22 THEN 0 ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) s WHERE id>=2 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,active,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE active AND id>=1 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,LAG(id,CASE WHEN id=0 THEN NULL ELSE CAST(0.0/(22-id) AS INTEGER) END,MOD(id,0)) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2',
                    'SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(5999-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM generate_series(0,5999) t(id)) s WHERE id>=2048 ORDER BY id LIMIT 2 OFFSET 1',
                ]:check(sql)
                failures=[]
                for denominator,limit in [('id',1),('22-id',22)]:
                    sql='SELECT id,v FROM (SELECT id,LAG(id,CAST(100.0/('+denominator+') AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT '+str(limit)
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and pg_errors and pg_errors[0]['C']=='22012',(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                sql='SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE v>=1 ORDER BY id LIMIT 1'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                (root/'filtered-window-prefix-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'output_dependent_filter_gate':sql},indent=2)+'\n')
                print('PASS filtered window prefix '+str(len(evidence))+' PG results, two errors and output-dependent gate',flush=True);return
            if args.case=='window-consumer-audit':
                probes=[
                    ('filtered_stop','SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1'),
                    ('filtered_skipped_error','SELECT id,v FROM (SELECT id,LAG(id,CAST(100.0/id AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1'),
                    ('partitioned_stop','SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS FIRST,id LIMIT 1'),
                ]
                results=[]
                for name,sql in probes:
                    expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'));rows,errors,_,_=client.query(sql)
                    if name=='filtered_stop':assert not errors and not pg_errors and rows==expected,(name,rows,errors,expected,pg_errors)
                    if name=='filtered_skipped_error':assert not rows and errors and pg_errors and errors[0]['C']=='XX000' and pg_errors[0]['C']=='22012',(name,rows,errors,expected,pg_errors)
                    results.append({'name':name,'sql':sql,'expected':expected,'pg_errors':pg_errors,'actual':rows,'errors':errors,'matches':not errors and not pg_errors and rows==expected})
                (root/'window-consumer-audit.json').write_text(json.dumps({'baseline':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'probes':results},indent=2)+'\n')
                print('AUDIT '+','.join(r['name']+('=result-match' if r['matches'] else '=inspect-errors') for r in results),flush=True);return
            if args.case=='typed-scalar':
                cardinality=[]
                for kind,value in [('uuid',"'00000000-0000-0000-0000-000000000001'::uuid"),('bytea',"'abc'::bytea")]:
                    source='(VALUES (1,'+value+'),(2,NULL::'+kind+')) b(k,v)'
                    outer='(VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k)'
                    check('SELECT a.k,(SELECT b.v FROM '+source+' WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST')
                    check('SELECT a.k,(SELECT b.v FROM '+source+' WHERE b.k=a.k) FROM '+outer+' GROUP BY a.k ORDER BY a.k NULLS FIRST')
                    duplicate='(VALUES (1,'+value+'),(1,'+value+'),(2,NULL::'+kind+'),(2,NULL::'+kind+')) b(k,v)'
                    check('SELECT a.k,(SELECT DISTINCT b.v FROM '+duplicate+' WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST')
                    check('WITH rhs AS (SELECT * FROM '+source+') SELECT a.k,(SELECT b.v FROM rhs b WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST LIMIT 3')
                    sql='SELECT a.k,(SELECT b.v FROM '+duplicate+' WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST'
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql)
                    assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                    cardinality.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                (root/'typed-scalar-acceptance.json').write_text(json.dumps({'queries':evidence,'cardinality_errors':cardinality},indent=2)+'\n')
                print('PASS typed scalar '+str(len(evidence))+' PG results and two cardinality errors',flush=True);return
            if args.case=='nested-scalar':
                for sql in [
                    'SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT (SELECT COUNT(*) FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id AND b.id<3) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,COALESCE((SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id),-1) FROM business.items a ORDER BY a.id LIMIT 3',
                    'WITH rhs AS (SELECT id,amount FROM business.items) SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM rhs c WHERE c.id=b.id) FROM rhs b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.k,(SELECT (SELECT MAX(c.v) FROM (VALUES (1,CAST(NULL AS INTEGER)),(1,CAST(NULL AS INTEGER)),(2,7),(2,7)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2),(CAST(NULL AS INTEGER))) b(k) WHERE b.k=a.k) FROM (VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k) ORDER BY a.k NULLS FIRST',
                ]:check(sql)
                sql='SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id'
                rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                (root/'nested-scalar-acceptance.json').write_text(json.dumps({'queries':evidence,'cardinality_error':{'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']}},indent=2)+'\n')
                print('PASS nested scalar '+str(len(evidence))+' PG results and cardinality error',flush=True);return
            if args.case=='correlated-quantified':
                left='(VALUES (1,1),(1,2),(1,CAST(NULL AS INTEGER)),(2,1),(3,CAST(NULL AS INTEGER)),(4,4),(CAST(NULL AS INTEGER),1)) a(k,v)'
                right='(VALUES (1,1),(1,1),(1,CAST(NULL AS INTEGER)),(2,3),(2,5),(4,CAST(NULL AS INTEGER)),(5,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) b(k,v)'
                for operation in ['=ANY','<>ANY','<ANY','<=ANY','>ALL','>=ALL','=ALL','<>ALL','IN','NOT IN']:
                    sql='SELECT a.k,a.v,a.v '+operation+'(SELECT b.v FROM '+right+' WHERE b.k=a.k) FROM '+left+' ORDER BY a.k NULLS FIRST,a.v NULLS FIRST'
                    check(sql)
                for suffix in [
                    'WHERE a.v IN(SELECT b.v FROM '+right+' WHERE b.k=a.k)',
                    'WHERE NOT(a.v<ALL(SELECT b.v FROM '+right+' WHERE b.k=a.k))',
                    'WHERE (a.v=ANY(SELECT b.v FROM '+right+' WHERE b.k=a.k)) IS UNKNOWN',
                ]:check('SELECT a.k,a.v FROM '+left+' '+suffix+' ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
                check('SELECT a.id,a.id=ANY(SELECT b.id FROM business.items b WHERE b.active=a.active AND b.id<3),a.id<ALL(SELECT b.id FROM business.items b WHERE b.active=a.active AND b.id<3) FROM business.items a ORDER BY a.id')
                (root/'correlated-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'strict single-column comparisons over pure correlated relations; per-key NULL and empty input'},indent=2)+'\n')
                print('PASS correlated quantified '+str(len(evidence))+' PG results',flush=True);return
            if args.case=='closeout-audit':
                probes=[
                    ('offset_lag','SELECT id,LAG(id,CASE WHEN id=22 THEN CAST(100.0/(id-id) AS INTEGER) ELSE 1 END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
                    ('offset_lead','SELECT id,LEAD(id,CASE WHEN id=22 THEN CAST(100.0/(id-id) AS INTEGER) ELSE 1 END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
                    ('correlated_any','SELECT a.id,a.id=ANY(SELECT b.id FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id'),
                    ('correlated_all','SELECT a.id,a.id<ALL(SELECT b.id FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id'),
                    ('nested_exists','SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id AND EXISTS(SELECT 1 FROM business.items c WHERE c.active=b.active)) FROM business.items a ORDER BY a.id'),
                    ('nested_scalar','SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
                    ('scalar_uuid',"SELECT a.id,(SELECT b.v FROM (VALUES (0,'00000000-0000-0000-0000-000000000001'::uuid),(1,NULL::uuid)) b(id,v) WHERE b.id=a.id) FROM business.items a ORDER BY a.id"),
                    ('scalar_blob','SELECT a.id,(SELECT b.v FROM (VALUES (0,NULL::bytea),(1,NULL::bytea)) b(id,v) WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
                ]
                results=[]
                for name,sql in probes:
                    expected=oracle(sql.replace('business.items','items'));rows,errors,_,_=client.query(sql)
                    results.append({'name':name,'sql':sql,'expected':expected,'actual':rows,'errors':errors,'matches':not errors and rows==expected})
                (root/'closeout-audit.json').write_text(json.dumps({'baseline':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'probes':results},indent=2)+'\n')
                print('AUDIT '+','.join(r['name']+('=pass' if r['matches'] else '=gap') for r in results),flush=True);return
            if args.case=='window-prefix':
                for sql in [
                    'SELECT id,LAG(id,CASE WHEN id=22 THEN CAST(100.0/(id-id) AS INTEGER) ELSE 1 END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,LEAD(id,CASE WHEN id=22 THEN CAST(100.0/(id-id) AS INTEGER) ELSE 1 END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,LAG(CAST(100.0/id AS INTEGER),CASE WHEN id=0 THEN NULL ELSE CAST(0.0/(id-22) AS INTEGER) END,MOD(id,0)) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,LEAD(MOD(id,0),CAST(100.0/(id+1) AS INTEGER),id+10) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,LAG(id,CASE WHEN id=0 THEN CAST(-1.0 AS INTEGER) ELSE CAST(0.0/(id-22) AS INTEGER) END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2',

                    'SELECT id,LAG(CAST(100.0/(22-id) AS INTEGER),0,-9) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,LEAD(CAST(100.0/(22-id) AS INTEGER),1,-9) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,LEAD(id,1,CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,FIRST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,LAST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2 OFFSET 1',
                    'SELECT id,NTH_VALUE(CAST(100.0/(22-id) AS INTEGER),1) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,NTH_VALUE(id,CASE WHEN id=22 THEN 0 ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,NTH_VALUE(id,CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,NTH_VALUE(CAST(100.0/id AS INTEGER),CASE WHEN id=0 THEN NULL ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2',
                    'SELECT id,NTH_VALUE(MOD(id,0),CASE WHEN id=22 THEN 0 ELSE 1 END) OVER(ORDER BY id GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) FROM business.items ORDER BY id LIMIT 2',


                ]:check(sql)
                sql='SELECT id,LAG(CAST(100.0/(22-id) AS INTEGER),0,-9) OVER(ORDER BY id) FROM business.items ORDER BY id DESC LIMIT 2'
                sort_error=native_baseline(sql)
                sql='SELECT NTH_VALUE(id,CASE WHEN id=0 THEN 0 ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM business.items LIMIT 1'
                nth_error=native_baseline(sql)
                sql='SELECT LAG(id,CAST(100.0/id AS INTEGER),-1) OVER(ORDER BY id) FROM business.items LIMIT 1'
                offset_error=native_baseline(sql)
                (root/'window-prefix-acceptance.json').write_text(json.dumps({'queries':evidence,'error':sort_error,'nth_error':nth_error,'offset_error':offset_error},indent=2)+'\n')
                print('PASS window value/default prefix demand',flush=True);return
            grouping_series_sql=[
                'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST,value',
                'SELECT active,label,GROUPING(active,label),COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<4 GROUP BY CUBE(active,label) ORDER BY GROUPING(active,label),active NULLS FIRST,label NULLS FIRST,value',
                'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<0 GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST,value',
                'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items GROUP BY GROUPING SETS ((active),(active),()) ORDER BY GROUPING(active),active NULLS FIRST,value',
                'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<3 GROUP BY ROLLUP(active) HAVING GROUPING(active)=1 OR COUNT(*)>1 ORDER BY GROUPING(active),active NULLS FIRST,value',
            ]
            if args.case=='grouping-series':
                (root/'grouping-series.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(grouping_series_sql[0])+')')[0][0])
                for sql in grouping_series_sql:check(sql)
                (root/'grouping-series-acceptance.json').write_text(json.dumps({'queries':evidence},indent=2)+'\n')
                print('PASS grouping series seeds',flush=True);return
            if args.case=='expression-exists':
                for sql in [
                    "SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(b.label,'x')<>COALESCE(a.label,'x') AND b.id<=a.id) AS matched FROM business.items a ORDER BY a.id",
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END<COALESCE(a.id,0)) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id=CASE WHEN a.active THEN a.id ELSE -1 END) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) AS same,EXISTS(SELECT 1 FROM business.items b WHERE CAST(b.id AS BIGINT)<CAST(a.id AS BIGINT)) AS smaller FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(a.active,false)=true AND b.id<2) AS present,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(a.active,false)=true AND b.id<0) AS empty FROM business.items a ORDER BY a.id',
                    "SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(b.label,'x')<>COALESCE(a.label,'x') OR CAST(b.id AS BIGINT)<CAST(a.id AS BIGINT)) AS matched FROM business.items a ORDER BY a.id",
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id=COALESCE(a.id,0)) AS matched FROM (VALUES (NULL::integer),(0),(2),(2)) a(id) ORDER BY a.id NULLS FIRST',
                    "WITH s AS MATERIALIZED(SELECT id,label FROM business.items WHERE id<5) SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM s b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x') AND b.id<CASE WHEN a.active THEN a.id ELSE 0 END)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST",
                ]:check(sql)
                for sql in [
                    'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(0),(2),(2)) b(id) WHERE COALESCE(b.id,0)<a.id) FROM business.items a ORDER BY a.id',
                    'WITH s AS MATERIALIZED(SELECT * FROM (VALUES (NULL::integer),(0),(2),(2)) t(id)) SELECT a.id,EXISTS(SELECT 1 FROM s b WHERE b.id<a.id OR b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT COUNT(*) FROM (VALUES (NULL::integer),(0),(2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (0),(2)) b(id) WHERE b.id<0 AND b.id<a.id) FROM business.items a ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,EXISTS(SELECT DISTINCT b.label FROM business.items b WHERE b.id<a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,NOT EXISTS(SELECT DISTINCT ON(b.label) b.label FROM business.items b WHERE b.id<a.id ORDER BY b.label,b.id DESC) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT DISTINCT b.id FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT DISTINCT MOD(b.id,0) FROM business.items b WHERE b.id<a.id OR b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT DISTINCT b.id FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE b.id<a.id) FROM business.items a ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id LIMIT 1) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id LIMIT 3) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT DISTINCT b.label FROM business.items b WHERE b.id<a.id OR b.id=a.id LIMIT NULL) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE b.id<a.id LIMIT (1+1)) FROM business.items a ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OFFSET 0) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id LIMIT 1 OFFSET NULL) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2),(3)) b(id) WHERE b.id=a.id OFFSET 1),NOT EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2),(3)) b(id) WHERE b.id=a.id LIMIT 1 OFFSET 2) FROM business.items a ORDER BY a.id',
                    'SELECT a.active,EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active LIMIT NULL OFFSET (1+1)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id LIMIT 0),NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id LIMIT (1-1)) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT DISTINCT b.label FROM business.items b WHERE b.id<a.id OR b.id=a.id LIMIT 0) FROM business.items a ORDER BY a.id',
                    'SELECT a.active,COUNT(*) FILTER(WHERE NOT EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active LIMIT 0)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST',
                ]:check(sql)
                for sql in [
                    "SELECT a.id,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x')) FROM business.items a ORDER BY a.id",
                    'SELECT a.id,(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END=COALESCE(a.id,0)) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT MAX(b.amount) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT COUNT(*) FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE COALESCE(b.id,0)=COALESCE(a.id,0) HAVING COUNT(*)>1) FROM (VALUES (NULL::integer),(0),(2),(2),(3)) a(id) ORDER BY a.id NULLS FIRST',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(b.id,0)=COALESCE(a.id,0) HAVING COUNT(*)=0) FROM business.items a ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    "SELECT a.id,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x') GROUP BY COALESCE(b.label,'x')) FROM business.items a ORDER BY a.id",
                    'SELECT a.id,(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END=COALESCE(a.id,0) GROUP BY CASE WHEN b.active THEN b.id ELSE 0 END HAVING COUNT(*)>1) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE COALESCE(b.id,0)=COALESCE(a.id,0) GROUP BY COALESCE(b.id,0) HAVING COUNT(*)>1) FROM (VALUES (NULL::integer),(0),(2),(2),(3)) a(id) ORDER BY a.id NULLS FIRST',
                    'SELECT a.id,(SELECT MAX(b.amount) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT) GROUP BY CAST(b.id AS BIGINT)) FROM business.items a ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    "SELECT a.label,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x')) FROM business.items a GROUP BY a.label ORDER BY a.label NULLS FIRST",
                    'SELECT a.active,(SELECT MAX(b.amount) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST',
                    'SELECT a.active,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false) GROUP BY COALESCE(b.active,false) HAVING COUNT(*)>1) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST',
                    'SELECT a.active,COUNT(*) FROM business.items a GROUP BY a.active HAVING (SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false))>1 ORDER BY a.active NULLS FIRST',
                ]:check(sql)
                for sql in [
                    "WITH s AS MATERIALIZED(SELECT a.id,a.active,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x')) AS n FROM business.items a) SELECT s.active,SUM(s.n),COUNT(t.id) FROM s LEFT JOIN (SELECT id FROM business.items WHERE id<4) t ON s.id=t.id GROUP BY s.active HAVING SUM(s.n)>0 ORDER BY s.active NULLS FIRST LIMIT 2 OFFSET 1",
                    'WITH s AS MATERIALIZED(SELECT a.id,(SELECT MAX(b.amount) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) AS v FROM business.items a) SELECT id,v FROM (SELECT id,v FROM s WHERE id<4 UNION SELECT id,v FROM s WHERE id<2) u ORDER BY id DESC LIMIT 3',
                    'WITH s AS (SELECT a.id,(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END=COALESCE(a.id,0)) AS v FROM business.items a) SELECT id,v,ROW_NUMBER() OVER(ORDER BY id),COUNT(v) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM s ORDER BY id LIMIT 8 OFFSET 1',
                    'SELECT id FROM (SELECT id FROM business.items WHERE id<5 INTERSECT SELECT a.id FROM business.items a WHERE EXISTS(SELECT 1 FROM (VALUES (0),(2),(2),(4)) b(id) WHERE b.id=a.id)) x EXCEPT SELECT id FROM business.items WHERE id=2 ORDER BY id',
                    'SELECT DISTINCT a.active,COALESCE((SELECT MAX(b.amount) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false)),0) AS v FROM business.items a ORDER BY a.active NULLS FIRST LIMIT 2',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,(SELECT b.amount FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT b.label FROM business.items b WHERE b.id=a.id AND b.id<2) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT b.id FROM (VALUES (NULL::integer),(2)) b(id) WHERE COALESCE(b.id,0)=COALESCE(a.id,0)) FROM (VALUES (NULL::integer),(0),(2),(3)) a(id) ORDER BY a.id NULLS FIRST',
                    'SELECT a.id,CASE WHEN a.id=2 THEN NULL::integer ELSE (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) END FROM business.items a ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a LIMIT 1',
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1',
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a LIMIT 0',
                    'SELECT a.id,COALESCE(a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id)) FROM business.items a ORDER BY a.id',
                    'SELECT COUNT((SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id)) FILTER(WHERE a.id<>2) FROM business.items a',
                ]:
                    if 'ORDER BY a.id LIMIT 1' in sql:(root/'sorted-scalar-demand.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    check(sql)
                for sql in [
                    'SELECT a.id,(SELECT b.amount FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id',
                    'SELECT a.id,(SELECT b.active FROM business.items b WHERE b.id=a.id AND b.id<2) FROM business.items a GROUP BY a.id ORDER BY a.id',
                    'SELECT a.id,CASE WHEN a.id=2 THEN NULL::integer ELSE (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) END FROM business.items a GROUP BY a.id ORDER BY a.id',
                    'SELECT a.id,COUNT(*) FROM business.items a GROUP BY a.id HAVING (SELECT b.amount FROM business.items b WHERE b.id=a.id)>100 ORDER BY a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,GROUPING(a.id),(SELECT b.amount FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                    'SELECT a.id,GROUPING(a.id),(SELECT b.active FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY GROUPING SETS ((a.id),()) ORDER BY GROUPING(a.id),a.id',
                    'SELECT a.id,GROUPING(a.id),CASE WHEN GROUPING(a.id)=1 OR a.id=2 THEN NULL::integer ELSE (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) END FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,GROUPING(a.id),(SELECT b.id FROM (VALUES (NULL::integer),(2),(3)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                    "SELECT a.label,GROUPING(a.label),(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=a.label) FROM business.items a GROUP BY ROLLUP(a.label) ORDER BY GROUPING(a.label),a.label NULLS FIRST",
                    'SELECT a.id,GROUPING(a.id),(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE -1 END=a.id) FROM business.items a GROUP BY GROUPING SETS ((a.id),()) ORDER BY GROUPING(a.id),a.id',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,GROUPING(a.id),(SELECT b.amount FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id',
                    'SELECT a.id,GROUPING(a.id),(SELECT COUNT(*) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) FROM business.items a GROUP BY GROUPING SETS ((a.id),()) ORDER BY GROUPING(a.id),a.id',
                    'SELECT a.active,GROUPING(a.active),(SELECT COUNT(*) FROM business.items b WHERE b.active=NOT a.active) FROM business.items a GROUP BY ROLLUP(a.active) ORDER BY GROUPING(a.active),a.active NULLS FIRST',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,(SELECT DISTINCT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT DISTINCT b.id FROM (VALUES (NULL::integer),(NULL::integer)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a ORDER BY a.id',
                    "SELECT a.id,(SELECT DISTINCT b.label FROM (VALUES (2,'x'::text),(2,'x')) b(id,label) WHERE b.id=a.id) FROM business.items a ORDER BY a.id",
                ]:check(sql)
                for sql in [
                    'SELECT a.id,(SELECT DISTINCT ON(b.id) b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id ORDER BY b.id DESC) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT DISTINCT ON(b.id) b.id FROM (VALUES (NULL::integer),(NULL::integer)) b(id) WHERE COALESCE(b.id,0)=a.id ORDER BY b.id NULLS FIRST) FROM business.items a ORDER BY a.id',
                    "SELECT a.id,(SELECT DISTINCT ON(b.label) b.label FROM (VALUES (2,'x'::text),(2,'x')) b(id,label) WHERE b.id=a.id ORDER BY b.label,b.id DESC) FROM business.items a ORDER BY a.id",
                    "SELECT a.id,(SELECT DISTINCT b.ts FROM (VALUES (2,TIMESTAMP '2026-10-27 12:34:56.123456'),(2,TIMESTAMP '2026-10-27 12:34:56.123456')) b(id,ts) WHERE b.id=a.id) FROM business.items a ORDER BY a.id",
                ]:check(sql)
                for sql in [
                    'SELECT a.id,(SELECT b.active FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT b.active FROM business.items b WHERE b.id=a.id AND b.id<2) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1 OFFSET 1',
                ]:check(sql)
                for sql in [
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1 OFFSET 3',
                    'SELECT (SELECT DISTINCT ON(b.id) b.id FROM (VALUES (NULL::integer),(0)) b(id) WHERE COALESCE(b.id,0)=a.id ORDER BY b.id) FROM business.items a',
                    'SELECT (SELECT DISTINCT b.id FROM (VALUES (NULL::integer),(0)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a',
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a GROUP BY a.id',
                    'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id)',
                    'SELECT (SELECT b.active FROM (VALUES (2,true),(2,false)) b(id,active) WHERE b.id=a.id) FROM business.items a',
                    'SELECT (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a',
                    'SELECT (SELECT b.id FROM (VALUES (NULL::integer),(NULL::integer)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a',
                ]:
                    rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].casefold().casefold(),(sql,rows,errors)
                    expected,oracle_errors,_,_=oracle_client.query(sql.replace('business.items','items'));assert oracle_errors and oracle_errors[0]['C']=='21000',(sql,expected,oracle_errors)
                    error_evidence.append({'sql':sql,'code':errors[0]['C']})
                query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
                body='PREPARE series_expr(integer,integer,boolean) AS SELECT * FROM generate_series(COALESCE($1,1),CASE WHEN $3 THEN $2 ELSE COALESCE($2,3) END,CASE WHEN $1 IS NULL THEN 1 ELSE 1 END) WITH ORDINALITY t(v,n) ORDER BY n'
                query(body);oracle(body)
                for arguments in ('NULL,NULL,false','2,4,true','3,1,true','NULL,NULL,true','NULL,2,NULL'):
                    check('EXECUTE series_expr('+arguments+')')
                query('DEALLOCATE series_expr');oracle('DEALLOCATE series_expr')
                body='PREPARE series_condition(integer,integer,boolean,boolean) AS SELECT * FROM generate_series($1,CASE WHEN ($3 AND $4) OR NOT $3 THEN $2 ELSE $1 END,CASE WHEN $1<=$2 THEN 1 ELSE -1 END) WITH ORDINALITY t(v,n) ORDER BY n'
                query(body);oracle(body)
                for arguments in ('1,3,true,true','3,1,false,NULL','1,3,NULL,false','1,3,true,NULL','NULL,3,false,true','1,NULL,false,true'):
                    check('EXECUTE series_condition('+arguments+')')
                query('DEALLOCATE series_condition');oracle('DEALLOCATE series_condition')
                body='PREPARE series_simple(integer,integer,boolean) AS SELECT * FROM generate_series(CASE WHEN $3 IS TRUE THEN COALESCE($1,1) WHEN $3 IS FALSE THEN 1 ELSE COALESCE($1,1) END,CASE $3 WHEN true THEN $2 WHEN false THEN COALESCE($2,3) ELSE $1 END,CASE WHEN $3 IS UNKNOWN THEN 1 WHEN $3 IS NOT FALSE THEN 1 ELSE 2 END) WITH ORDINALITY t(v,n) ORDER BY n'
                query(body);oracle(body)
                for arguments in ('1,3,true','2,4,false','2,4,NULL','NULL,3,true','NULL,NULL,false','NULL,3,NULL'):
                    check('EXECUTE series_simple('+arguments+')')
                query('DEALLOCATE series_simple');oracle('DEALLOCATE series_simple')
                body='PREPARE series_clamp(integer,integer,integer) AS SELECT * FROM generate_series(GREATEST(0,$1),LEAST($2,5),NULLIF($3,0)) WITH ORDINALITY t(v,n) ORDER BY n'
                query(body);oracle(body)
                for arguments in ('-2,8,2','NULL,NULL,1','2,4,0','2,4,NULL','6,2,-2'):
                    check('EXECUTE series_clamp('+arguments+')')
                query('DEALLOCATE series_clamp');oracle('DEALLOCATE series_clamp')
                for sql in [
                    'SELECT generate_series(1,3)',
                    'SELECT generate_series(1,4) AS value ORDER BY 1 DESC LIMIT 2',
                    'SELECT generate_series(1,3,0) LIMIT 0',
                    'SELECT generate_series(1,3,0) WHERE false',
                ]:check(sql)
                body='PREPARE target_series(integer,integer) AS SELECT generate_series(COALESCE($1,1),COALESCE($2,3)) AS value ORDER BY 1'
                query(body);oracle(body);check('EXECUTE target_series(NULL,2)');query('DEALLOCATE target_series');oracle('DEALLOCATE target_series')
                for sql in [
                    "SELECT 'x'::text AS tag,generate_series(1,3) AS value,NULL::bigint AS absent ORDER BY 2",
                    'SELECT 7 AS tag,generate_series(1,4) AS value ORDER BY 2 DESC LIMIT 2',
                    'SELECT true AS tag,generate_series(1,3,0) AS value LIMIT 0',
                ]:check(sql)
                body='PREPARE target_companion(integer,boolean) AS SELECT CASE WHEN $2 IS TRUE THEN COALESCE($1,7) ELSE 9 END AS tag,generate_series(1,3) AS value ORDER BY 2'
                query(body);oracle(body)
                for arguments in ('NULL,true','2,false','2,NULL'):check('EXECUTE target_companion('+arguments+')')
                query('DEALLOCATE target_companion');oracle('DEALLOCATE target_companion')
                for sql in [
                    'SELECT id,generate_series(1,3) FROM business.items WHERE id=0',
                    'SELECT a.id,a.label,generate_series(3,1,-1) AS value FROM business.items a WHERE a.id<2 ORDER BY a.id,value',
                    'SELECT a.id,generate_series(1,3) AS value FROM business.items a WHERE a.id<0 ORDER BY a.id,value',
                    'SELECT a.id,generate_series(NULL::integer,3) AS value FROM business.items a ORDER BY a.id,value',
                    'SELECT a.id,generate_series(1,3) AS value FROM business.items a WHERE a.id<2 ORDER BY a.id,value LIMIT 2 OFFSET 1',
                ]:check(sql)







                for sql in [
                    'WITH x AS (SELECT id,active FROM business.items WHERE id<2) SELECT id,generate_series(1,2) AS value FROM x ORDER BY id,value',
                    'WITH x AS MATERIALIZED(SELECT id,label FROM business.items WHERE id<2) SELECT id,label,generate_series(1,2) AS value FROM x ORDER BY id,value',
                    'WITH x AS MATERIALIZED(SELECT id FROM business.items WHERE id<2) SELECT a.id,generate_series(1,2) AS value FROM x a JOIN x b ON a.id=b.id ORDER BY a.id,value',
                    'WITH x AS MATERIALIZED(SELECT id,active FROM business.items WHERE id<4) SELECT DISTINCT ON(active) active,id,generate_series(1,2) AS value FROM x ORDER BY active NULLS FIRST,id',
                    'WITH x AS MATERIALIZED(SELECT id FROM business.items WHERE id<0) SELECT id,generate_series(1,2) AS value FROM x ORDER BY id,value',
                ]:check(sql)
                check('SELECT DISTINCT ON(tag) 7 AS tag,generate_series(1,3) AS value ORDER BY tag')
                for sql in grouping_series_sql:check(sql)

                for sql in [
                    'SELECT COUNT(*),generate_series(1,2) AS value FROM business.items ORDER BY value',
                    'SELECT a.active,COUNT(*),MIN(a.amount),generate_series(1,2) AS value FROM business.items a GROUP BY a.active HAVING COUNT(*)>0 ORDER BY a.active NULLS FIRST,value',
                    'SELECT COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<0 ORDER BY value',
                    'SELECT active,COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<0 GROUP BY active ORDER BY active NULLS FIRST,value',
                    'SELECT DISTINCT COUNT(*),generate_series(1,2) AS value FROM business.items GROUP BY id ORDER BY value',
                ]:check(sql)

                for sql in [
                    'SELECT DISTINCT ON(a.active) a.active,a.id,generate_series(1,2) AS value FROM business.items a WHERE a.id<4 ORDER BY a.active NULLS FIRST,a.id',
                    'SELECT DISTINCT ON(a.id) a.id,generate_series(1,3) AS value FROM business.items a WHERE a.id=0 ORDER BY a.id,value DESC',
                    'SELECT DISTINCT a.active,generate_series(1,2) AS value FROM business.items a WHERE a.id<4 ORDER BY a.active NULLS FIRST,value',
                ]:check(sql)

                check("SELECT (SELECT DISTINCT ON(b.id) b.label FROM (VALUES (2,'x'::text),(2,'y')) b(id,label) WHERE b.id=a.id ORDER BY b.id,b.label) FROM business.items a ORDER BY a.id")
                scalar_many="SELECT (SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x') GROUP BY b.id) FROM business.items a"
                rows,errors,_,_=client.query(scalar_many)
                assert not rows and errors and 'more than one row' in errors[0]['M'].casefold(),(rows,errors)
                pending=[]
                for sql in [
                    'SELECT a.id,(SELECT COUNT(*) FROM business.items b WHERE b.id=COALESCE(a.id,0)) FROM business.items a GROUP BY ROLLUP(a.id)',
                    'SELECT EXISTS(SELECT 1 FROM business.items b WHERE CAST(b.amount AS SMALLINT)<a.id) FROM business.items a',
                    'SELECT EXISTS(SELECT 1 FROM business.items b WHERE MOD(b.id,0)<a.id) FROM business.items a',
                    'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id+a.id<a.amount) FROM business.items a',
                ]:
                    pending.append(native_baseline(sql,ordered=False))
                query('CREATE ROLE lemo_reader; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(id) ON business.items TO lemo_reader; SET ROLE lemo_reader')
                sql='SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.amount<a.id LIMIT 0) FROM business.items a'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
                pending.append({'sql':sql,'reason':'retained inner relation column permission 42501'})
                query('RESET ROLE')
                sql='SELECT EXISTS(SELECT 1 FROM (VALUES (MOD(1,0))) b(id) WHERE b.id<a.id) FROM business.items a'
                pending.append(native_baseline(sql,ordered=False))
                (root/'expression-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'cardinality_errors':error_evidence,'scope':'pure correlated expression paths and scalar guards; no unsafe arithmetic/cast or general Apply'},indent=2)+'\n')
                print('PASS pure expression correlation keys and casts',flush=True);return
            if args.case=='boolean-exists':
                for sql in [
                    'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OR b.amount>a.amount) FROM business.items a',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND (b.id<a.id OR b.amount>a.amount)) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE (b.id<a.id AND b.id>=a.id) OR (b.id=a.id AND b.label=a.label)) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<0 OR b.id<a.id) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT a.id,a.n,EXISTS(SELECT 1 FROM business.items b WHERE (b.id>=a.id AND b.id<a.n) OR b.amount=a.n) AS matched,NOT EXISTS(SELECT 1 FROM business.items b WHERE (b.id>=a.id AND b.id<a.n) OR b.amount=a.n) AS absent FROM (VALUES (0,1),(0,1),(NULL::integer,3),(2,NULL::integer),(NULL,NULL),(24,30)) a(id,n) ORDER BY a.id NULLS FIRST,a.n NULLS FIRST',
                    'WITH s AS MATERIALIZED(SELECT id,active,label FROM business.items WHERE id<5) SELECT a.id,CASE WHEN a.id<5 THEN EXISTS(SELECT 1 FROM s b WHERE b.active=a.active AND (b.id<a.id OR b.label=a.label)) ELSE false END AS matched FROM business.items a ORDER BY a.id LIMIT 7',
                    'SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM business.items b WHERE (b.active=a.active AND b.id<a.id) OR b.label<a.label)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST',
                ]:check(sql)
                pending=[]
                local_alternatives='SELECT EXISTS(SELECT 1 FROM business.items b WHERE '+ ' OR '.join('(b.id<a.id AND b.id='+str(i)+')' for i in range(65))+') FROM business.items a'
                check(local_alternatives,ordered=False) # Preserve the older local-filter OR capability.
                products=['(b.id'+op+'a.id OR b.amount'+op+'a.amount)' for op in ('<','<=','>','>=','<>','=')]+['(b.id<a.amount OR b.amount<a.id)']
                too_many='SELECT EXISTS(SELECT 1 FROM business.items b WHERE '+ ' AND '.join(products)+') FROM business.items a'
                evidence.append(native_oracle(too_many,ordered=False))
                for sql in ['SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OR MOD(b.id,0)>a.id) FROM business.items a']:
                    pending.append(native_oracle(sql,error=('XX000','division by zero')))
                (root/'boolean-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'scope':'bounded pure Boolean EXISTS branches through existing Mark/InitPlan; no execution or full regression'},indent=2)+'\n')
                print('PASS Boolean correlated EXISTS with NULL/NOT and branch demand gates',flush=True);return
            if args.case=='compound-exists':
                for sql in [
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND b.id<a.id) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id>a.id AND b.id<=a.amount) AS matched FROM business.items a ORDER BY a.id',
                    'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.amount>a.amount) FROM business.items a',
                    'SELECT a.id,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.label=a.label AND b.id<a.id) AS absent FROM business.items a ORDER BY a.id',
                    'SELECT a.id,a.n,EXISTS(SELECT 1 FROM business.items b WHERE b.id>=a.id AND b.id<a.n) AS present,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id>=a.id AND b.id<a.n) AS absent FROM (VALUES (0,1),(0,1),(NULL::integer,3),(2,NULL::integer),(NULL,NULL),(24,30)) a(id,n) ORDER BY a.id NULLS FIRST,a.n NULLS FIRST',
                    'WITH s AS MATERIALIZED(SELECT id,active,label FROM business.items WHERE id<5) SELECT a.id,CASE WHEN a.id<4 THEN EXISTS(SELECT 1 FROM s b WHERE b.active=a.active AND b.id<a.id AND b.label=a.label) ELSE false END AS matched FROM business.items a ORDER BY a.id LIMIT 6',
                    'SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND b.id<a.id)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST',
                    'SELECT a.id FROM business.items a WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.label=a.label AND b.id<a.id) ORDER BY a.id LIMIT 5',
                ]:check(sql)
                check('SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OR b.amount>a.amount) FROM business.items a')
                pending=[]
                for sql in [
                    'SELECT (a.id,a.amount) IN (SELECT b.id,b.amount FROM business.items b) FROM business.items a',
                ]:
                    evidence.append(native_oracle(sql,ordered=False))
                (root/'compound-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'scope':'truth-only conjunctive Mark, nullable/multi-column RHS; no full regression or execution'},indent=2)+'\n')
                print('PASS conjunctive correlated EXISTS with complete RHS truth semantics',flush=True);return
            if args.case=='comparison-exists':
                for operator in ('<','<=','>','>=','<>'):
                    check('SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id'+operator+'a.id) AS inside,EXISTS(SELECT 1 FROM business.items b WHERE a.id'+operator+'b.id) AS outside FROM business.items a ORDER BY a.id')
                check('SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.id<0) AS present FROM (VALUES (NULL::integer),(0),(22),(22)) a(id) ORDER BY a.id NULLS FIRST')
                check('SELECT a.id,EXISTS(SELECT MOD(b.id,0) FROM business.items b WHERE b.label<>a.label AND b.id<4) AS present,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.label<a.label) AS absent FROM business.items a ORDER BY a.id')
                check('WITH s AS MATERIALIZED(SELECT id FROM business.items WHERE id<3) SELECT a.id,CASE WHEN a.id<3 THEN EXISTS(SELECT 1 FROM s b WHERE b.id<a.id) ELSE false END AS present FROM business.items a ORDER BY a.id LIMIT 6')
                check('SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.id<2)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST')
                check('SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.amount>a.amount) FROM business.items a')
                pending=[]
                for sql in [
                    'SELECT EXISTS(SELECT 1 FROM business.items b WHERE MOD(b.id,0)<a.id) FROM business.items a',
                ]:
                    pending.append(native_oracle(sql,error=('XX000','division by zero')))
                (root/'comparison-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'scope':'single comparison correlated EXISTS through existing ANY mark; no new protocol or execution'},indent=2)+'\n')
                print('PASS correlated comparison EXISTS, NULL/empty/duplicates and combinations',flush=True);return
            if args.case=='window-initialization':
                query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
                oracle('CREATE TEMP TABLE date_values(id integer,day date)')
                values=db.execute('SELECT id,CAST(day AS VARCHAR) FROM read_parquet('+literal(dates_file)+') ORDER BY id').fetchall()
                oracle('INSERT INTO date_values VALUES '+','.join('('+str(i)+','+('NULL' if day is None else literal(day))+')' for i,day in values))
                def prepared(name,types,body,cases,*,postgres_frame=False):
                    statement='PREPARE '+name+'('+types+') AS '+body
                    query(statement);oracle(statement.replace('business.items','items').replace('business.date_values','date_values'))
                    for arguments,state in cases:
                        sql='EXECUTE '+name+'('+arguments+')'
                        if postgres_frame:
                            check(sql)
                            continue
                        reference=body
                        parameters=arguments.split(',');declarations=types.split(',')
                        for index in range(len(parameters),0,-1):
                            reference=reference.replace('$'+str(index),'CAST('+parameters[index-1]+' AS '+declarations[index-1]+')')
                        reference=reference.replace('business.items','read_parquet('+literal(typed)+')').replace('business.date_values','read_parquet('+literal(dates_file)+')')
                        try:db.execute(reference).fetchall()
                        except duckdb.Error as failure:
                            message=next((text for text in ['division by zero','out of range','negative','NULL'] if text.casefold() in str(failure).casefold()),None)
                            assert message is not None,(sql,str(failure))
                            error_evidence.append(native_oracle(sql,reference=reference,error=('XX000',message)))
                        else:evidence.append(native_oracle(sql,reference=reference))
                    query('DEALLOCATE '+name);oracle('DEALLOCATE '+name)
                # PG's NTILE support function can clear active frame offsets
                # while leaving their expression pointers in WindowAgg.
                for frame in ('1 PRECEDING','NULL PRECEDING','-1 PRECEDING'):
                    check('SELECT id,NTILE(2) OVER(ORDER BY id ROWS BETWEEN '+frame+' AND CURRENT ROW) FROM business.items ORDER BY id')
                body='SELECT id,NTILE(2) OVER(ORDER BY id ROWS BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id'
                prepared('ntile_canonical_frame','bigint,bigint',body,
                         [('1,1',None),('NULL,1',None),('-1,1',None),('1,0',None)],postgres_frame=True)
                for mode in ('ROWS','GROUPS'):
                    body='SELECT id,COUNT(*) OVER(ORDER BY id '+mode+' BETWEEN ($1+$2) PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id'
                    prepared('count_offsets','bigint,bigint',body,[('1,1',None)])
                for mode in ('ROWS','GROUPS','RANGE'):
                    body='SELECT id,LAG(id,1,-1) OVER w,LEAD(id,1,-1) OVER w,RANK() OVER w FROM business.items WINDOW w AS (ORDER BY id '+mode+' BETWEEN ($1+$2) PRECEDING AND CURRENT ROW) ORDER BY id'
                    prepared('ignored_numeric','bigint,bigint',body,[('1,1',None),('NULL,1','22004'),('-2,1','22013')])
                body='SELECT id,LAG(id,1,-1) OVER w,NTILE(3) OVER w FROM business.date_values WHERE id<>14 WINDOW w AS (ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) ORDER BY id'
                prepared('ignored_calendar','interval,double precision',body,[("INTERVAL '1 month',2",None),("INTERVAL '-1 day',1",'22013'),("INTERVAL '1 day',0",'22012')])
                for suffix in (' WHERE id<0',' LIMIT 0'):
                    body='SELECT LAG(id) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items'+suffix
                    prepared('calendar_zero','interval,double precision',body,[("INTERVAL '1 day',0",None if suffix==' LIMIT 0' else '22012')])
                body='SELECT COUNT(*) OVER(ORDER BY id ROWS BETWEEN CAST($1/$2 AS BIGINT) PRECEDING AND CURRENT ROW) FROM business.items LIMIT 0'
                prepared('rows_zero','double precision,double precision',body,[('1,0',None)])
                (root/'window-initialization-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'generic_plan':True,'scope':'ROWS/GROUPS expressions and ignored-frame initialization; no execution or full regression'},indent=2)+'\n')
                print('PASS window offset initialization and ignored frames',flush=True);return
            if args.case=='calendar-expression':
                query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
                oracle('CREATE TEMP TABLE date_values(id integer,day date)')
                values=db.execute('SELECT id,CAST(day AS VARCHAR) FROM read_parquet('+literal(dates_file)+') ORDER BY id').fetchall()
                oracle('INSERT INTO date_values VALUES '+','.join('('+str(i)+','+('NULL' if day is None else literal(day))+')' for i,day in values))
                for expression,value,factor in [('$1/$2','1 month',12),('$1*$2','1 day',2.5),('$2*$1','1 day',2.5),('-(-$1)+INTERVAL \'1 day\'','1 day',1),('$1-INTERVAL \'1 day\'','3 days',1)]:
                    body='SELECT id,COUNT(*) OVER w,FIRST_VALUE(id) OVER w,LAST_VALUE(id) OVER w FROM business.date_values WINDOW w AS (ORDER BY day RANGE BETWEEN ('+expression+') PRECEDING AND CURRENT ROW) ORDER BY id'
                    statement='PREPARE calendar_expression(interval,double precision) AS '+body
                    query(statement);oracle(statement.replace('business.date_values','date_values'))
                    evidence.append(native_baseline(
                        'EXECUTE calendar_expression(INTERVAL '+literal(value)+','+str(factor)+')'))
                    query('DEALLOCATE calendar_expression');oracle('DEALLOCATE calendar_expression')
                for suffix in ('',' WHERE id<0',' LIMIT 0'):
                    body='SELECT COUNT(*) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items'+suffix
                    statement='PREPARE calendar_demand(interval,double precision) AS '+body
                    query(statement);oracle(statement.replace('business.items','items'))
                    sql="EXECUTE calendar_demand(INTERVAL '1 day',0)"
                    error_evidence.append(native_baseline(sql))
                    query('DEALLOCATE calendar_demand');oracle('DEALLOCATE calendar_demand')
                # Completed portals release their jobs. Hold one real bound
                # portal after its first row while observing the live plan.
                query('BEGIN READ ONLY');statement=b'calendar_wire';portal=b'calendar_live'
                body=b'SELECT COUNT(*) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.date_values'
                client.socket.sendall(packet(b'P',statement+b'\0'+body+b'\0'+struct.pack('!HII',2,1186,701)))
                parameters=[b'1 month',b'12'];bind=portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,2)
                for value in parameters:bind+=struct.pack('!I',len(value))+value
                bind+=struct.pack('!H',0)
                from rpc_fixture import observe_queries
                before_queries=set(observe_queries(endpoint))
                client.socket.sendall(packet(b'B',bind)+packet(b'E',portal+b'\0'+struct.pack('!I',1))+packet(b'S'))
                rows,errors,_,_=client.read_until(b'Z');assert len(rows)==1 and not errors,(rows,errors)
                saved=[]
                observed=observe_queries(endpoint)
                for query_id in set(observed)-before_queries:
                    plan=observed[query_id].execution_plan
                    if 'native_fragment' in plan:
                        target=root/('calendar-runtime-'+str(len(saved))+'.plan.txt');target.write_text(plan);saved.append(target)
                assert saved,'live observation lost native calendar execution'
                assert not list((root/'master').rglob('execution.plan'))
                assert not list((root/'master').rglob('plan.txt'))
                query('ROLLBACK')
                (root/'calendar-expression-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'generic_plan':True,'observed_native_execution_plans':list(map(str,saved)),'scope':'Worker initialization; basic interval arithmetic and LIMIT0; no execution or complete combinations'},indent=2)+'\n')
                print('PASS deferred calendar arithmetic and window initialization demand',flush=True)
                return
            filter_queries=[];filter_errors=[]
            for unit in ['ROWS','GROUPS','RANGE']:
                key='id' if unit=='ROWS' else 'MOD(id,4)'
                for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
                    frame='ORDER BY '+key+' '+unit+' BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE '+exclusion
                    calls=['COUNT(*) FILTER(WHERE active)','COUNT(label) FILTER(WHERE NOT active)',
                        'SUM(amount::NUMERIC(18,2)) FILTER(WHERE id%3=0)','AVG(id) FILTER(WHERE active)',
                        'MIN(label) FILTER(WHERE id<7)','MAX(day) FILTER(WHERE NULL)',
                        'BOOL_AND(active) FILTER(WHERE id>0)','CORR(id,amount) FILTER(WHERE id<10)',
                        'REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id<0)']
                    sql='SELECT id,'+','.join(call+' OVER w' for call in calls)+',RANK() OVER w,FIRST_VALUE('+key+') OVER w FROM business.items WINDOW w AS ('+frame+') ORDER BY id'
                    check(sql);filter_queries.append(sql)
                sql='SELECT id,COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0) OVER w,SUM(id) FILTER(WHERE MOD(id,0)=0) OVER w FROM business.items WINDOW w AS (ORDER BY id '+unit+' BETWEEN 1 PRECEDING AND 2 PRECEDING) ORDER BY id'
                check(sql);filter_queries.append(sql)
            for sql in [
                'SELECT id,COUNT(*) FILTER(WHERE NULL) OVER(),SUM(MOD(id,0)) FILTER(WHERE id<0) OVER() FROM business.items ORDER BY id',
                'SELECT id,AVG(n) FILTER(WHERE id>0) OVER(),SUM(n) FILTER(WHERE id>0) OVER() FROM (SELECT id,SUM(amount) n FROM business.items GROUP BY id) x ORDER BY id',
                'SELECT id,COUNT(*) FILTER(WHERE active) OVER w,SUM(amount) FILTER(WHERE id%2=0) OVER w FROM (SELECT * FROM business.items UNION ALL SELECT * FROM business.items) x WINDOW w AS (ORDER BY id GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) ORDER BY id',
                'SELECT id,COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0) OVER() FROM business.items WHERE false',
                'SELECT id,COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0) OVER() FROM business.items LIMIT 0',
                'SELECT id,COUNT(*) FILTER(WHERE MOD(100,id-2)>0) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2',
            ]:check(sql);filter_queries.append(sql)
            # FILTER is evaluated before even a constant-NULL argument, but
            # only for visited frame rows; these must not fold to plain zero.
            for expression in ['COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0)',
                'COUNT(*) FILTER(WHERE MOD(id,0)=0)','SUM(id) FILTER(WHERE MOD(id,0)=0)',
                'SUM(MOD(id,0)) FILTER(WHERE id>=0)',
                'REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id>=0)']:
                sql='SELECT '+expression+' OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items'
                filter_errors.append(native_baseline(sql))
            # The existing multi-argument COUNT extension retains its own NULL
            # short circuit; FILTER must protect every argument before that.
            assert query('SELECT COUNT(NULL::integer,MOD(id,0)) FILTER(WHERE id<0) OVER(),COUNT(NULL::integer,MOD(id,0)) FILTER(WHERE id>=0) OVER() FROM business.items')==[['0','0']]*23
            query('PREPARE window_filter_parameter(integer) AS SELECT id,SUM(MOD(id,$1)) FILTER(WHERE id<0) OVER(),COUNT(*) FILTER(WHERE id<$1) OVER() FROM business.items ORDER BY id')
            oracle('PREPARE window_filter_parameter(integer) AS SELECT id,SUM(MOD(id,$1)) FILTER(WHERE id<0) OVER(),COUNT(*) FILTER(WHERE id<$1) OVER() FROM items ORDER BY id')
            for value in ['0','NULL','3']:check('EXECUTE window_filter_parameter('+value+')')
            query('DEALLOCATE window_filter_parameter')
            sql='SELECT user_id FROM orders UNION ALL SELECT 1'
            assert Counter(map(tuple,query(sql)))==Counter([(str(i),) for i in range(1000)]+[('1',)]),sql
            for unit in ['ROWS','GROUPS','RANGE']:
                for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
                    frame=unit+' BETWEEN 1 PRECEDING AND 2 PRECEDING EXCLUDE '+exclusion
                    expressions=','.join(expression+' OVER w' for expression in ['COUNT(*)','COUNT(MOD(id,0))','SUM(MOD(id,0))','AVG(MOD(id,0))','MIN(MOD(id,0))','MAX(MOD(id,0))','VAR_POP(MOD(id,0))','STDDEV_SAMP(MOD(id,0))','REGR_COUNT(MOD(id,0),amount)','CORR(MOD(id,0),amount)'])
                    check('SELECT id,'+expressions+' FROM business.items WINDOW w AS (ORDER BY id '+frame+') ORDER BY id')
                for exclusion in ['CURRENT ROW','GROUP']:
                    check('SELECT id,COUNT(MOD(id,0)) OVER w,SUM(MOD(id,0)) OVER w FROM business.items WINDOW w AS (ORDER BY id '+unit+' BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE '+exclusion+') ORDER BY id')
            for direction in ['ASC','DESC']:
                for unit in ['ROWS','GROUPS','RANGE']:
                    first=0 if direction=='ASC' else 22
                    argument='MOD(id,id-'+str(first)+')'
                    for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
                        check('SELECT id,COUNT('+argument+') OVER w,SUM('+argument+') OVER w,AVG('+argument+') OVER w,MIN('+argument+') OVER w,MAX('+argument+') OVER w FROM business.items WINDOW w AS (ORDER BY id '+direction+' '+unit+' BETWEEN 1 FOLLOWING AND 2 FOLLOWING EXCLUDE '+exclusion+') ORDER BY id')
            check('SELECT id,SUM(MOD(id,22-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id')
            check('SELECT id,MIN(SUBSTRING(label,1,CASE WHEN active IS NULL THEN -1 ELSE 1 END)) OVER w,MAX(SUBSTRING(label,1,CASE WHEN active IS NULL THEN -1 ELSE 1 END)) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) ORDER BY id')
            check('SELECT id,SUM(CASE WHEN active IS NULL THEN MOD(id,0) ELSE amount END) OVER w,COUNT(*) OVER w,FIRST_VALUE(active) OVER w,DENSE_RANK() OVER w,RANK() OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) ORDER BY id')
            check('SELECT id,SUM(MOD(id,id)) OVER(ORDER BY id RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items WHERE false')
            check('SELECT id,MIN(CASE WHEN active IS NULL THEN MOD(id,0) ELSE NULL::integer END) OVER(ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM business.items ORDER BY id')
            check('SELECT id,SUM(MOD(id,id)) OVER( PARTITION BY active ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items ORDER BY id')
            check('SELECT id,MIN(CASE WHEN id=0 THEN MOD(id,0)::bigint ELSE n END) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM (SELECT id,COUNT(*) n FROM business.items GROUP BY id HAVING COUNT(*)>0) x ORDER BY id')
            check('SELECT a.id,b.id,SUM(MOD(b.id,b.id)) OVER(PARTITION BY a.id ORDER BY b.id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items a JOIN business.items b ON b.id<4 WHERE a.id<2 ORDER BY a.id,b.id')
            for datatype,constant in [('DATE',"DATE '2024-02-29'"),('TIME',"TIME '24:00:00'"),('TIMESTAMP',"TIMESTAMP '2024-02-29 12:00:00.123456'"),('TIMESTAMPTZ',"TIMESTAMPTZ '2024-02-29 12:00:00.123456+00'")]:
                check('SELECT id,MIN(CASE WHEN MOD(id,id)=0 THEN '+constant+' ELSE NULL::'+datatype+' END) OVER w,MAX(CASE WHEN MOD(id,id)=0 THEN '+constant+' ELSE NULL::'+datatype+' END) OVER w FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) ORDER BY id')
            check('SELECT id,SUM(MOD(id,id)) OVER(ORDER BY id::DOUBLE PRECISION RANGE BETWEEN 0.5 FOLLOWING AND 1.5 FOLLOWING) FROM business.items ORDER BY id')
            for datatype,key in [('DATE',"DATE '2024-02-29'"),('TIME',"TIME '24:00:00'"),('TIMESTAMP',"TIMESTAMP '2024-02-29 12:00:00.123456'")]:
                check('SELECT id,SUM(MOD(id,0)) OVER(ORDER BY '+key+" RANGE BETWEEN INTERVAL '0 days' PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM business.items ORDER BY id")
            for frame in ['ORDER BY id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING EXCLUDE CURRENT ROW','ORDER BY active NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES']:
                y='CASE WHEN active IS NULL THEN NULL::bigint ELSE amount END'
                calls=['VAR_SAMP(MOD(id,5))','VAR_POP(MOD(id,5))','STDDEV_SAMP(MOD(id,5))','STDDEV_POP(MOD(id,5))']+[name+'(MOD(id,5),'+y+')' for name in ['CORR','COVAR_SAMP','COVAR_POP','REGR_AVGX','REGR_AVGY','REGR_COUNT']]
                check('SELECT id,'+','.join(call+' OVER w' for call in calls)+' FROM business.items WINDOW w AS ('+frame+') ORDER BY id')
            check('SELECT id,SUM(CAST(MOD(id,id) AS NUMERIC(18,2))) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items ORDER BY id')
            for expression in ['SUM(MOD(id,0))','COUNT(MOD(id,0))','MIN(SUBSTRING(label,1,-id))','CORR(amount,MOD(id,0))','REGR_COUNT(NULL::double precision,MOD(id,0))','REGR_COUNT(MOD(id,0),NULL::double precision)']:
                sql='SELECT '+expression+' OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items'
                if expression.startswith('REGR_COUNT('):
                    # The native REGR_COUNT evaluates both arguments. The
                    # tuple compatibility rewrite can fold the NULL operand.
                    error_evidence.append(native_oracle(sql, error=('XX000', 'division by zero'),
                                                        rewrite_count=False))
                else:
                    error_evidence.append(native_baseline(sql))
            for expression in ['CASE WHEN id<0 THEN SUM(MOD(id,0)) OVER w ELSE 0 END','CASE WHEN active IS NULL THEN COUNT(MOD(id,0)) OVER w ELSE 0 END']:
                sql='SELECT id,'+expression+' FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) ORDER BY id'
                error_evidence.append(native_baseline(sql))
            for suffix in ['LIMIT 1','LIMIT 1 OFFSET 1','ORDER BY id LIMIT 2','ORDER BY id LIMIT 0']:
                check('SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items '+suffix)
            check('SELECT id,v FROM (SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) x WHERE id=0 LIMIT 1')
            partitioned_window='SELECT id,SUM(MOD(100,id-2)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items LIMIT 1'
            explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+partitioned_window)[0][0])[0]
            assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
            physical=explanation['Distributed Plan']
            hash_exchanges={exchange for exchange,buckets in re.findall(
                r'(?m)^exchange (\d+) output_port \d+ kind 0 buckets (\d+) ',physical) if int(buckets)>1}
            # The HashWindow scope belongs to the same Stage that reads the
            # Hash Exchange. A parallel scan elsewhere does not prove this.
            hash_window = (
                r'(?m)^format \d+ scope 7$|'
                r'^shuffle_read_skipped "unsupported-computation-domain node=\d+ scope=7"$'
            )
            readers=[section for section in explain_stage_sections(physical)
                     if re.search(hash_window,section)
                     and explain_task_count(section)>1
                     and any(item['kind']=='2' and item['exchange'] in hash_exchanges for item in input_summaries(section))]
            assert readers,physical
            tags=[]
            rows,errors,_,_=client.query(partitioned_window,command_tags=tags)
            assert not rows and not tags and len(errors)==1 and errors[0]['C']=='XX000' and (
                'remote task error' in errors[0]['M'] and 'division by zero' in errors[0]['M'].casefold()),(rows,errors,tags)
            distributed_error={'sql':partitioned_window,'plan':physical,'sqlstate':errors[0]['C'],'message':errors[0]['M']}
            for sql in [
                'SELECT id,v FROM (SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) x WHERE id=0 LIMIT 1',
            ]:
                check(sql)
            query('PREPARE aggregate_argument_parameter(integer) AS SELECT id,SUM(MOD(id,$1-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id')
            oracle('PREPARE aggregate_argument_parameter(integer) AS SELECT id,SUM(MOD(id,$1-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM items ORDER BY id')
            check('EXECUTE aggregate_argument_parameter(22)');check('EXECUTE aggregate_argument_parameter(NULL)');query('DEALLOCATE aggregate_argument_parameter')
            check('WITH x AS MATERIALIZED (SELECT id,SUM(id) OVER (ORDER BY id) AS v '
                  'FROM business.items WHERE id<3) SELECT a.id,a.v,b.v FROM x a JOIN x b ON a.id=b.id ORDER BY a.id')
            shared_sql='WITH x AS MATERIALIZED (SELECT id,SUM(MOD(id,id)) FILTER(WHERE id>0) OVER w v,COUNT(*) FILTER(WHERE active) OVER w n,REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id<0) OVER w r FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)) SELECT a.id,a.v,b.v,a.n,b.n,a.r,b.r FROM x a JOIN x b ON a.id=b.id ORDER BY a.id'
            check(shared_sql)
            replay_sql=shared_sql.replace('MOD(id,id)','MOD(id,CASE WHEN id=0 THEN 1 ELSE id END)').replace('MOD(id,0)','MOD(id,1)')
            expected=check(replay_sql);shared=query('SELECT pg_catalog.lemo_compile('+literal(replay_sql)+')')[0][0]
            shared_bound=root/'shared-aggregate-demand.bound';shared_bound.write_text(shared);assert_native_wire_composition(shared)
            run([install/'bin/pg_ctl','-D',oracle_data,'-m','fast','-w','stop']);oracle_process.wait(timeout=15)
            run([install/'bin/pg_ctl','-D',frontend/'data','-m','fast','-w','stop']);started=False
            expected=[tuple(None if v is None else int(v) for v in row) for row in expected]
            replay_output=execute_native(root/'shared-aggregate-demand-replay',['--native-query',shared_bound,'--partitions','3'])
            result_path=next(shlex.split(line.split('=',1)[1])[0] for line in replay_output.splitlines() if line.startswith('result='))
            replay_rows=db.execute('SELECT * FROM read_parquet('+literal(result_path)+')').fetchall()
            assert replay_rows==expected,(shared_bound,replay_rows,expected)
            (root/'aggregate-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'window_filter_queries':filter_queries,'window_filter_errors':filter_errors,'constant_union_1001_rows_checked':True,'distributed_window_error':distributed_error,'native_query_saved':True,'workers':[worker_endpoint,peer_endpoint]},indent=2)+'\n')
            print('PASS lazy aggregate arguments '+str(len(evidence))+' queries and '+str(len(error_evidence))+' selected-row errors',flush=True)
            return
        if args.case=='lazy-offset':
            evidence=[]
            def check_lazy(sql,expected,error=False):
                evidence.append(native_baseline(sql))
            for name,direction in [('LAG',-1),('LEAD',1)]:
                for step in [-1,0,1,2,None]:
                    for value,compute in [('CAST(CAST(100 AS DOUBLE PRECISION)/id AS INTEGER)',lambda i:round(100/i)),('CAST(CAST(100 AS DOUBLE PRECISION)/(22-id) AS INTEGER)',lambda i:round(100/(22-i)))]:
                        for fallback,default in [('CAST(-9 AS INTEGER)',lambda i:-9),('CAST(CAST(100 AS DOUBLE PRECISION)/id AS INTEGER)',lambda i:round(100/i))]:
                            sql='SELECT id,'+name+'('+value+','+('NULL' if step is None else str(step))+','+fallback+') OVER(ORDER BY id) AS v FROM business.items ORDER BY id'
                            expected=[];error=False
                            try:
                                for i in range(23):
                                    target=None if step is None else i+direction*step
                                    expected.append([i,None if target is None else compute(target) if 0<=target<23 else default(i)])
                            except ZeroDivisionError:error=True
                            check_lazy(sql,expected,error)
            requests=[
                ('SELECT id,LAG(CAST(1 AS DOUBLE PRECISION)/(22-id),MOD(id,3),CAST(CAST(100 AS DOUBLE PRECISION)/id AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id',[[i,1/(22-(i-i%3))] for i in range(23)]),
                ('SELECT id,LEAD(CAST(1 AS DOUBLE PRECISION)/id,CASE WHEN id=0 THEN NULL ELSE 0 END,CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id',[[i,None if i==0 else 1/i] for i in range(23)]),
                ('SELECT id,LAG(CAST(CAST(1 AS DOUBLE PRECISION)/id AS INTEGER),NULL,CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id',[[i,None] for i in range(23)]),
            ]
            for sql,expected in requests:check_lazy(sql,expected)
            for sql in [
                "SELECT id,LEAD(SUBSTRING('safe',1,id-1),1,'outside') OVER(ORDER BY id) FROM business.items ORDER BY id",
                "SELECT id,LAG(label,1,SUBSTRING('safe',1,-id)) OVER(ORDER BY id) FROM business.items ORDER BY id",
                "SELECT id,LAG(SUBSTRING('safe',1,id-1),NULL,SUBSTRING('safe',1,-id)) OVER(ORDER BY id) FROM business.items ORDER BY id",
            ]:
                actual=query(sql)
                if 'LEAD' in sql:wanted=[[str(i),'safe'[:min(i,4)] if i<22 else 'outside'] for i in range(23)]
                elif ',NULL,' in sql:wanted=[[str(i),None] for i in range(23)]
                else:wanted=[[str(i),'' if i==0 else None if (i-1)%5==0 else '你好'] for i in range(23)]
                assert actual==wanted,(sql,actual,wanted);evidence.append({'sql':sql,'error_expected':False})
            mixed="SELECT id,ROW_NUMBER() OVER w,SUM(amount) OVER w,LAG(CAST(1 AS DOUBLE PRECISION)/(22-id),1,CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)) OVER w,LAST_VALUE(id) OVER w,LEAD(id) OVER w FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id"
            # The first LAG default is required and must fail, even with other outputs.
            check_lazy(mixed,[],True)
            mixed=mixed.replace('CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)','-9.0')
            rows=query(mixed)
            for i,row in enumerate(rows):
                expected=[str(i),str(i+1),str(sum(j*10 for j in range(max(0,i-1),min(23,i+2)))), -9.0 if i==0 else 1/(23-i),str(min(22,i+1)),None if i==22 else str(i+1)]
                assert row[:3]==expected[:3] and math.isclose(float(row[3]),expected[3],rel_tol=1e-14) and row[4:]==expected[4:],(i,row,expected)
            evidence.append({'sql':mixed,'error_expected':False})
            runtime_mixed = (
                'SELECT id,LAG(id,CAST(MOD(id,3) AS INTEGER),-1) OVER (ORDER BY id),'
                'SUM(amount) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) '
                'FROM business.items ORDER BY id'
            )
            evidence.append(native_baseline(runtime_mixed))
            peers='SELECT id,ROW_NUMBER() OVER w AS n,LAG(ABS(id),1,CAST(100.0/(id+1) AS INTEGER)) OVER w,LEAD(ABS(id),1,CAST(100.0/(id+1) AS INTEGER)) OVER w,SUM(amount) OVER w FROM business.items WINDOW w AS (ORDER BY label NULLS FIRST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY n'
            rows=query(peers)
            for i,row in enumerate(rows):
                current=int(row[0]);previous=int(rows[i-1][0]) if i else round(100/(current+1));following=int(rows[i+1][0]) if i+1<len(rows) else round(100/(current+1))
                assert row[1:]==[str(i+1),str(previous),str(following),str(current*10+(int(rows[i-1][0])*10 if i else 0))],(peers,i,rows)
            evidence.append({'sql':peers,'error_expected':False})
            partitioned='SELECT id,LAG(CAST(100.0/(22-id) AS INTEGER),1,CAST(100.0/(CASE WHEN id<=2 THEN 1 ELSE 0 END) AS INTEGER)) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY id'
            groups={}
            for i in range(23):groups.setdefault(None if i%7==0 else i%2==0,[]).append(i)
            expected={}
            for members in groups.values():
                for position,i in enumerate(members):expected[i]=100 if position==0 else round(100/(22-members[position-1]))
            check_lazy(partitioned,[[i,expected[i]] for i in range(23)])
            sql='WITH x AS MATERIALIZED (SELECT id,LEAD(CAST(1 AS DOUBLE PRECISION)/id) OVER(ORDER BY id) AS v FROM business.items) SELECT a.id,a.v FROM x a JOIN x b ON a.id=b.id WHERE a.id>3 ORDER BY a.id LIMIT 5'
            check_lazy(sql,[[i,1/(i+1)] for i in range(4,9)])
            check_lazy('SELECT id,LAG(CAST(1 AS DOUBLE PRECISION)/id,MOD(id,0),0) OVER(ORDER BY id) FROM business.items',[],True)
            for condition in ['false','id=22']:
                sql='SELECT id,LAG(CAST(1 AS DOUBLE PRECISION)/(22-id),1,-9) OVER(ORDER BY id) FROM business.items WHERE '+condition+' ORDER BY id'
                check_lazy(sql,[] if condition=='false' else [[22,-9]])
            saved=query('SELECT pg_catalog.lemo_compile('+literal(mixed)+')')[0][0];assert_native_wire_composition(saved)
            (root/'lazy-offset.bound').write_text(saved)
            (root/'lazy-offset-acceptance.json').write_text(json.dumps({'checks':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS lazy LAG/LEAD '+str(len(evidence))+' independent value/offset/default/error checks',flush=True)
            return
        if args.case=='window-values':
            evidence=[];descriptions=[]
            def value_fields(description):
                offset=2;fields=[]
                for _ in range(struct.unpack('!H',description[:2])[0]):
                    end=description.index(b'\0',offset);offset=end+1
                    _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18;fields.append((oid,typmod))
                return fields
            samples=[('items','id'),('items','amount'),('items','label'),('items','active'),('items','day'),('money','price'),('small_numbers','value'),('real_numbers','value')]+[('lag_'+name,'value') for name in lag_types]
            for table,value in samples:
                relation='business.'+table
                base,errors,desc,_=client.query('SELECT id,'+value+' FROM '+relation+' ORDER BY id');assert not errors,errors
                source_type=value_fields(desc)[1]
                spec='ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW'
                sql='SELECT id,FIRST_VALUE('+value+') OVER w,LAST_VALUE('+value+') OVER w,NTH_VALUE('+value+',2) OVER w FROM '+relation+' WINDOW w AS ('+spec+') ORDER BY id'
                actual,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
                expected=[]
                for i,row in enumerate(base):
                    chosen=[base[j][1] for j in range(max(0,i-1),min(len(base),i+2)) if j!=i]
                    expected.append([row[0],chosen[0] if chosen else None,chosen[-1] if chosen else None,chosen[1] if len(chosen)>1 else None])
                assert actual==expected,(sql,actual,expected)
                assert value_fields(desc)[1:]==[source_type]*3,(sql,value_fields(desc),source_type)
                evidence.append(sql);descriptions.append(value_fields(desc))
            for frame in ['ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING','ROWS BETWEEN CURRENT ROW AND CURRENT ROW','ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING','RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING']:
                for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
                    sql='SELECT id,FIRST_VALUE(active) OVER w,LAST_VALUE(active) OVER w,NTH_VALUE(active,2) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST '+frame+' EXCLUDE '+exclusion+') ORDER BY id'
                    # ROWS offsets need a total order; GROUPS/RANGE peers retain Boolean identity.
                    if frame.startswith('ROWS'):sql=sql.replace('ORDER BY active NULLS FIRST','ORDER BY id')
                    wanted=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
                    assert query(sql)==wanted,(sql,query(sql),wanted);evidence.append(sql)
            requests=[
                'SELECT id,previous,LAST_VALUE(previous) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS following FROM (SELECT id,LAST_VALUE(amount) OVER(ORDER BY id DESC) AS previous FROM business.items) t ORDER BY id',
                'SELECT id,previous,RANK() OVER(ORDER BY id DESC) AS following FROM (SELECT id,RANK() OVER(ORDER BY id) AS previous FROM business.items) t ORDER BY id',
                'SELECT id,FIRST_VALUE(amount) OVER w,LAST_VALUE(amount) OVER w,NTH_VALUE(amount,CASE WHEN id=0 THEN NULL WHEN id=1 THEN 1 ELSE 2 END) OVER w,SUM(amount) OVER w,ROW_NUMBER() OVER w,LAG(amount) OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) ORDER BY id',
                'SELECT id,FIRST_VALUE(amount) OVER(ORDER BY id),LAST_VALUE(amount) OVER(ORDER BY id),NTH_VALUE(amount,0) OVER(ORDER BY id) FROM business.items WHERE false ORDER BY id',
                'SELECT id,NTH_VALUE(amount,NULL) OVER(ORDER BY id),NTH_VALUE(amount,2147483647) OVER(ORDER BY id) FROM business.items ORDER BY id',
                'SELECT id,FIRST_VALUE(amount) OVER(ORDER BY id ROWS BETWEEN 9223372036854775807 FOLLOWING AND UNBOUNDED FOLLOWING) FROM business.items ORDER BY id',
                'WITH x AS MATERIALIZED (SELECT id,LAST_VALUE(price) OVER(ORDER BY id) AS v FROM business.money) SELECT a.id,a.v,b.v FROM x a JOIN x b ON a.id=b.id ORDER BY a.id',
                'SELECT id,AVG(price),FIRST_VALUE(AVG(price)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),LAST_VALUE(AVG(price)) OVER(ORDER BY id),NTH_VALUE(AVG(price),1) OVER(ORDER BY id) FROM business.money GROUP BY id ORDER BY id',
                'SELECT id,FIRST_VALUE(NULL::text) OVER(ORDER BY id),LAST_VALUE(NULL::text) OVER(ORDER BY id),NTH_VALUE(NULL::text,1) OVER(ORDER BY id) FROM business.items ORDER BY id',
            ]
            for sql in requests:
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','read_parquet('+literal(money)+')')
                if '9223372036854775807 FOLLOWING' in sql:wanted=[[str(i),None] for i in range(23)]
                else:wanted=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                assert query(sql)==wanted,(sql,query(sql),wanted);evidence.append(sql)
            query('PREPARE nth_parameters(integer) AS SELECT id,NTH_VALUE(label,$1) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id')
            for n in ['1','2','NULL']:
                wanted=[[None if v is None else str(v) for v in row] for row in db.execute('SELECT id,NTH_VALUE(label,'+n+') OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()]
                assert query('EXECUTE nth_parameters('+n+')')==wanted
            for n in ['0','-1']:
                evidence.append(native_baseline('EXECUTE nth_parameters('+n+')',reference='SELECT id,NTH_VALUE(label,CAST('+n+' AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM read_parquet('+literal(typed)+') ORDER BY id'))
            query('DEALLOCATE nth_parameters')
            def frame_lazy(sql,expected,error=False):
                evidence.append(native_baseline(sql,ordered='ORDER BY id' in sql))
            full='ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'
            for function,order in [('FIRST_VALUE','DESC'),('LAST_VALUE','ASC')]:
                frame_lazy('SELECT id,'+function+'(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id '+order+' '+full+') FROM business.items ORDER BY id',[[str(i),str(round(100/22))] for i in range(23)])
            for function in ['FIRST_VALUE','LAST_VALUE']:
                frame_lazy('SELECT id,'+function+'(MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM business.items ORDER BY id',[[str(i),None] for i in range(23)])
            frame_lazy('SELECT id,NTH_VALUE(CAST(100.0/id AS INTEGER),2) OVER(ORDER BY id '+full+') FROM business.items ORDER BY id',[[str(i),'100'] for i in range(23)])
            frame_lazy('SELECT id,NTH_VALUE(MOD(id,0),NULL) OVER(ORDER BY id '+full+') FROM business.items ORDER BY id',[[str(i),None] for i in range(23)])
            frame_lazy('SELECT id,LAST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id',[[str(i),None if i==0 else str(round(100/(23-i)))] for i in range(23)])
            frame_lazy('SELECT id,NTH_VALUE(id,CAST(100.0/(id+1) AS INTEGER)) OVER(ORDER BY id '+full+') FROM business.items ORDER BY id',[[str(i),str(round(100/(i+1))-1) if round(100/(i+1))<=23 else None] for i in range(23)])
            frame_lazy('SELECT FIRST_VALUE(SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items',[[None] for _ in range(23)])
            for request in ['SELECT NTH_VALUE(amount,MOD(id,0)) OVER(ORDER BY id) FROM business.items',
                            'SELECT NTH_VALUE(amount,MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM business.items',
                            'SELECT FIRST_VALUE(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id) FROM business.items',
                            'SELECT LAST_VALUE(SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items']:
                frame_lazy(request,None,True)

            for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
                sql='SELECT id,FIRST_VALUE(id) OVER w,FIRST_VALUE(CAST(100.0/id AS INTEGER)) OVER w,LAST_VALUE(id) OVER w,LAST_VALUE(CAST(100.0/id AS INTEGER)) OVER w,NTH_VALUE(id,2) OVER w,NTH_VALUE(CAST(100.0/id AS INTEGER),2) OVER w,SUM(amount) OVER w,ROW_NUMBER() OVER w,LAG(id) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING EXCLUDE '+exclusion+') ORDER BY id'
                evidence.append(native_baseline(sql))
            frame_lazy('SELECT id,FIRST_VALUE(MOD(id,0)) OVER w,LAST_VALUE(MOD(id,0)) OVER w,NTH_VALUE(MOD(id,0),1) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) ORDER BY id',[[str(i),None,None,None] for i in range(23)])
            frame_lazy('SELECT NTH_VALUE(amount,MOD(id,0)) OVER(ORDER BY id) FROM business.items WHERE false',[])
            lazy_sql='SELECT id,FIRST_VALUE(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM business.items ORDER BY id'
            lazy_saved=query('SELECT pg_catalog.lemo_compile('+literal(lazy_sql)+')')[0][0];assert_native_wire_composition(lazy_saved)
            (root/'lazy-frame-values.bound').write_text(lazy_saved)
            saved=query('SELECT pg_catalog.lemo_compile('+literal(requests[2])+')')[0][0];assert_native_wire_composition(saved)
            (root/'window-values.bound').write_text(saved)
            (root/'window-values-acceptance.json').write_text(json.dumps({'queries':evidence,'types':len(samples),'descriptions':descriptions,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS FIRST/LAST/NTH '+str(len(evidence))+' queries, 19 type identities, frames, NULLs, parameters, nested scopes and errors',flush=True)
            return
        if args.case=='window-frames':
            evidence=[]
            base=[(int(r[0]),int(r[1]),r[2]) for r in query('SELECT id,amount,active FROM business.items')]
            exclusions=['NO OTHERS','CURRENT ROW','GROUP','TIES']
            frames=[('UNBOUNDED PRECEDING AND CURRENT ROW',None,0),('1 PRECEDING AND CURRENT ROW',-1,0),
                    ('CURRENT ROW AND 1 FOLLOWING',0,1),('1 PRECEDING AND 1 FOLLOWING',-1,1),
                    ('CURRENT ROW AND CURRENT ROW',0,0),('2 PRECEDING AND 1 PRECEDING',-2,-1),
                    ('1 PRECEDING AND 2 PRECEDING',-1,-2),('9223372036854775807 FOLLOWING AND UNBOUNDED FOLLOWING',9223372036854775807,None)]
            for descending in [False,True]:
                ordered=sorted(base,key=lambda r:(r[2] is not None,r[2]=='t'),reverse=descending)
                peers=[]
                for row in ordered:
                    if not peers or peers[-1][0][2]!=row[2]:peers.append([])
                    peers[-1].append(row)
                for frame,start,end in frames:
                    for exclusion in exclusions:
                        expected={}
                        for group,rows in enumerate(peers):
                            lo=0 if start is None else max(0,group+start)
                            hi=len(peers)-1 if end is None else min(len(peers)-1,group+end)
                            selected=[row for g in range(lo,hi+1) for row in peers[g]] if lo<=hi else []
                            for row in rows:
                                chosen=[candidate[1] for candidate in selected if
                                        (exclusion!='CURRENT ROW' or candidate[0]!=row[0]) and
                                        (exclusion!='GROUP' or candidate[2]!=row[2]) and
                                        (exclusion!='TIES' or candidate[2]!=row[2] or candidate[0]==row[0])]
                                expected[row[0]]=[None if not chosen else str(sum(chosen)),str(len(chosen)),None if not chosen else str(min(chosen)),None if not chosen else str(max(chosen))]
                        spec='ORDER BY active '+('DESC NULLS LAST' if descending else 'ASC NULLS FIRST')+' GROUPS BETWEEN '+frame+' EXCLUDE '+exclusion
                        sql='SELECT id,SUM(amount) OVER w,COUNT(*) OVER w,MIN(amount) OVER w,MAX(amount) OVER w FROM business.items WINDOW w AS ('+spec+') ORDER BY id'
                        wanted=[[str(i)]+expected[i] for i in sorted(expected)]
                        actual=query(sql);assert actual==wanted,(sql,actual,wanted);evidence.append(sql)
            for unit,frame in [('ROWS','UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'),('ROWS','CURRENT ROW AND CURRENT ROW'),('RANGE','UNBOUNDED PRECEDING AND CURRENT ROW')]:
                for exclusion in exclusions:
                    sql='SELECT id,SUM(amount) OVER w,COUNT(*) OVER w,RANK() OVER w,CUME_DIST() OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST '+unit+' BETWEEN '+frame+' EXCLUDE '+exclusion+') ORDER BY id'
                    wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                    actual=query(sql)
                    normalized=[[int(r[0]),None if r[1] is None else Decimal(r[1]),int(r[2]),int(r[3]),float(r[4])] for r in actual]
                    assert normalized==[list(r) for r in wanted],(sql,actual,wanted);evidence.append(sql)
            sql='SELECT id,SUM(amount) OVER w,LAG(id) OVER w,ROW_NUMBER() OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id'
            wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
            actual=query(sql);assert [[int(r[0]),None if r[1] is None else Decimal(r[1]),None if r[2] is None else int(r[2]),int(r[3])] for r in actual]==[list(r) for r in wanted],(actual,wanted);evidence.append(sql)
            query('PREPARE group_offset(bigint) AS SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN $1 PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM business.items ORDER BY id')
            for offset in ['0','1','9223372036854775807']:
                wanted=db.execute('SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN '+offset+' PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()
                assert [[int(v) for v in row] for row in query('EXECUTE group_offset('+offset+')')]==[list(row) for row in wanted]
            reference='SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN CAST(NULL AS BIGINT) PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM read_parquet('+literal(typed)+') ORDER BY id'
            evidence.append(native_baseline('EXECUTE group_offset(NULL)',reference=reference))
            try:
                db.execute(reference.replace('CAST(NULL AS BIGINT)','CAST(-1 AS BIGINT)')).fetchall()
            except duckdb.OutOfRangeException as failure:
                assert 'Invalid GROUPS PRECEDING value' in str(failure),failure
            else:
                raise AssertionError('native GROUPS oracle accepted a negative offset')
            rows,errors,_,_=client.query('EXECUTE group_offset(-1)')
            assert not rows and len(errors)==1 and errors[0]['C']=='XX000' and \
                'Invalid GROUPS PRECEDING value' in errors[0]['M'],(rows,errors)
            evidence.append('EXECUTE group_offset(-1)')
            query('DEALLOCATE group_offset')
            for condition in ['false','id=0']:
                request='SELECT id,SUM(amount) OVER(ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM business.items WHERE '+condition+' ORDER BY id'
                wanted=db.execute(request.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                assert [[int(row[0]),None if row[1] is None else Decimal(row[1])] for row in query(request)]==[list(row) for row in wanted];evidence.append(request)
            saved=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
            envelope=shlex.split(saved)
            assert len(envelope)==2 and envelope[0]=='LEMO_NATIVE_QUERY',saved[:100]
            assert envelope[1].splitlines()[0]=='LEMO_NATIVE_COMPOSITION',saved[:100]
            (root/'window-frames.bound').write_text(saved)
            (root/'window-frames-acceptance.json').write_text(json.dumps({'queries':evidence,'independent_group_formulas':64,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS GROUPS/EXCLUDE '+str(len(evidence))+' SQL cases, independent peers, parameters, errors, mixed windows',flush=True)
            return
        if args.case=='quantified-subquery':
            evidence=[]
            routing_evidence=[]
            outer=' FROM business.items a JOIN business.items c ON a.id=c.id CROSS JOIN business.money m'
            rhs='SELECT b.id FROM business.items b WHERE b.id<3'
            routing_queries=[
                'SELECT a.id,m.id'+outer+' WHERE a.id IN ('+rhs+') ORDER BY 1,2',
                'SELECT a.id,m.id'+outer+' WHERE a.id NOT IN ('+rhs+') ORDER BY 1,2',
                'SELECT a.id,m.id,a.id IN ('+rhs+'),a.id NOT IN ('+rhs+')'+outer+' ORDER BY 1,2',
                'SELECT a.id,m.id'+outer+' WHERE a.id=8 OR a.id IN ('+rhs+') ORDER BY 1,2',
                'SELECT a.id,m.id'+outer+' WHERE false AND a.id IN ('+rhs+') ORDER BY 1,2',
                'SELECT a.id,m.id'+outer+' WHERE a.id IN (SELECT b.id FROM business.items b WHERE b.id IN (SELECT id FROM business.money)) ORDER BY 1,2',
                'WITH x AS MATERIALIZED (SELECT id FROM business.items WHERE id<3) SELECT a.id,m.id'+outer+' WHERE a.id IN (SELECT id FROM x) AND a.id IN (SELECT id FROM x) ORDER BY 1,2',
            ]
            for quantifier in ['ANY','ALL']:
                for condition in ['false','id=0','id<4']:
                    routing_queries.append('SELECT a.id,m.id,a.amount = '+quantifier+
                        ' (SELECT amount FROM business.items WHERE '+condition+')'+outer+' ORDER BY 1,2')
            for sql in routing_queries:
                wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','money')).fetchall()
                expected=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in wanted]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                saved=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert '__parameter_' not in saved and '__domain_' not in saved,(sql,saved)
                routing_evidence.append({'sql':sql,'rows':len(actual),'no_generated_parameter_domain':True})
            # Real RHS references still take the existing correlated lowering.
            for quantifier in ['ANY','ALL']:
                sql='SELECT a.id,a.amount = '+quantifier+' (SELECT b.amount FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id'
                expected=[[str(row[0]),None if row[1] is None else 't' if row[1] else 'f'] for row in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                routing_evidence.append({'sql':sql,'rows':len(actual),'correlated_rhs':True})
            (root/'in-subquery-routing-acceptance.json').write_text(json.dumps(routing_evidence,indent=2)+'\n')
            for quantifier in ['ANY','ALL']:
                for operator in ['=','<>','<','<=','>','>=']:
                    for condition in ['id<6','false','id=0','id<3','id=1']:
                        sql='SELECT id,amount '+operator+' '+quantifier+' (SELECT amount FROM business.items WHERE '+condition+') AS result FROM business.items ORDER BY id'
                        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
                        wanted=[[str(r[0]),None if r[1] is None else 't' if r[1] else 'f'] for r in db.execute(oracle).fetchall()]
                        actual=query(sql)
                        assert actual==wanted,(sql,actual,wanted)
                        evidence.append(sql)
            for quantifier in ['ANY','ALL']:
                for condition in ['false','id<3','id=0']:
                    sql='SELECT id,NULL::bigint = '+quantifier+' (SELECT amount FROM business.items WHERE '+condition+') AS result FROM business.items ORDER BY id'
                    wanted=[[str(r[0]),None if r[1] is None else 't' if r[1] else 'f'] for r in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
                    assert query(sql)==wanted,sql;evidence.append(sql)
            for table,path,value in [('items',typed,'label'),('items',typed,'day'),('money',money,'price'),('real_numbers',real_file,'value')]:
                for quantifier in ['ANY','ALL']:
                    for operator in ['=','<>','<','<=','>','>=']:
                        sql='SELECT id,'+value+' '+operator+' '+quantifier+' (SELECT '+value+' FROM business.'+table+' WHERE id<3) AS result FROM business.'+table+' ORDER BY id'
                        wanted=[[str(r[0]),None if r[1] is None else 't' if r[1] else 'f'] for r in db.execute(sql.replace('business.'+table,'read_parquet('+literal(path)+')')).fetchall()]
                        assert query(sql)==wanted,sql;evidence.append(sql)
            sql='WITH x AS MATERIALIZED (SELECT amount FROM business.items WHERE id<5) SELECT id FROM business.items WHERE amount>=ALL(SELECT amount FROM x WHERE amount IS NOT NULL) ORDER BY id LIMIT 3'
            wanted=[[str(r[0])] for r in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
            assert query(sql)==wanted,sql;evidence.append(sql)
            (root/'quantified-subquery-acceptance.json').write_text(json.dumps({'queries':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS comparison ANY/ALL '+str(len(evidence))+' NULL/empty/duplicate/CTE queries',flush=True)
            if args.case=='quantified-subquery':return
        if args.case=='fractional-ranking':
            evidence=[]
            for partition in ['', 'PARTITION BY active ']:
                for order in ['amount','amount DESC NULLS FIRST','label NULLS LAST','day,id DESC']:
                    spec=partition+'ORDER BY '+order
                    for frame in ['', ' ROWS BETWEEN 1 PRECEDING AND CURRENT ROW', ' GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES']:
                        sql='SELECT id,PERCENT_RANK() OVER w AS p,CUME_DIST() OVER w AS c FROM business.items WINDOW w AS ('+spec+frame+') ORDER BY id'
                        wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                        actual=query(sql)
                        assert [[int(r[0]),float(r[1]),float(r[2])] for r in actual]==[list(r) for r in wanted],(sql,actual,wanted)
                        evidence.append(sql)
            for condition in ['id=1','false','id<3']:
                sql='SELECT id,PERCENT_RANK() OVER(ORDER BY id),CUME_DIST() OVER(ORDER BY id) FROM business.items WHERE '+condition+' ORDER BY id'
                wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                assert [[int(r[0]),float(r[1]),float(r[2])] for r in query(sql)]==[list(r) for r in wanted],sql
                evidence.append(sql)
            mixed='SELECT id,PERCENT_RANK() OVER w,CUME_DIST() OVER w,SUM(amount) OVER w,LAG(id) OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id'
            wanted=db.execute(mixed.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
            actual=query(mixed)
            assert [[int(r[0]),float(r[1]),float(r[2]),None if r[3] is None else Decimal(r[3]),None if r[4] is None else int(r[4])] for r in actual]==[list(r) for r in wanted],(actual,wanted)
            evidence.append(mixed)
            nested='SELECT id,p,c FROM (SELECT id,PERCENT_RANK() OVER(ORDER BY amount) p,CUME_DIST() OVER(ORDER BY amount) c FROM business.items) t WHERE p>=0.5 ORDER BY c,id LIMIT 7 OFFSET 1'
            wanted=db.execute(nested.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
            assert [[int(r[0]),float(r[1]),float(r[2])] for r in query(nested)]==[list(r) for r in wanted],nested
            evidence.append(nested)
            saved=query('SELECT pg_catalog.lemo_compile('+literal(mixed)+')')[0][0]
            envelope = shlex.split(saved)
            assert len(envelope) == 2 and envelope[0] == 'LEMO_NATIVE_QUERY', saved
            assert envelope[1].splitlines()[0] == 'LEMO_NATIVE_COMPOSITION', saved
            (root/'fractional-ranking.bound').write_text(saved)
            (root/'fractional-ranking-acceptance.json').write_text(json.dumps({'queries':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS PERCENT_RANK/CUME_DIST '+str(len(evidence))+' queries, peer/NULL/frame/empty/singleton/mixed/nested',flush=True)
            if args.case=='fractional-ranking':return
        if args.case=='lag-lead':
            evidence=[];schemas=[]
            sources={'items':typed,'money':money,'small_numbers':small_file,'real_numbers':real_file,'floating':floating_file}
            def lag_fields(description):
                offset=2;fields=[]
                for _ in range(struct.unpack('!H',description[:2])[0]):
                    end=description.index(b'\0',offset);name=description[offset:end].decode();offset=end+1
                    _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18
                    fields.append((name,oid,typmod))
                return fields
            def lag_check(sql,oracle=None,ordered=True):
                reference=oracle or sql
                for name,path in sources.items():reference=reference.replace('business.'+name,'read_parquet('+literal(path)+')')
                expected=db.execute(reference);columns=expected.description;wanted=expected.fetchall()
                rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
                fields=lag_fields(desc);assert [f[0] for f in fields]==[f[0] for f in columns],(sql,fields,columns)
                def normalize(values):
                    result=[]
                    for value,(_,kind,*_) in zip(values,columns):
                        if value is None:result.append(None)
                        elif str(kind)=='BOOLEAN':result.append('t' if value in (True,'t') else 'f')
                        elif str(kind) in ('VARCHAR','DATE'):result.append(str(value))
                        elif str(kind) in ('FLOAT','DOUBLE'):
                            number=float(value)
                            result.append('NaN' if math.isnan(number) else str(number) if math.isinf(number) else struct.pack('!f',number) if str(kind)=='FLOAT' else number)
                        else:result.append(Decimal(str(value)))
                    return result
                actual=[tuple(normalize(row)) for row in rows]
                reference_rows=[tuple(normalize(row)) for row in wanted]
                assert (actual==reference_rows if ordered else Counter(actual)==Counter(reference_rows)),(sql,rows,wanted)
                evidence.append({'sql':sql,'fields':fields,'rows':len(rows),'ordered':ordered})
                return rows,fields
            types=[('items','id','id','-1'),('items','amount','id','-9'),('items','label','id',"'missing'"),
                   ('items','active','id','false'),('items','day','id',"DATE '2000-01-01'"),
                   ('money','price','id','CAST(-9 AS NUMERIC(18,2))'),('money','wide','id','CAST(0 AS NUMERIC(38,0))'),
                   ('small_numbers','value','id','CAST(0 AS SMALLINT)'),('real_numbers','value','id','CAST(0 AS REAL)'),
                   ('floating','value','value NULLS FIRST','CAST(0 AS DOUBLE PRECISION)')]
            for table,value,order,fallback in types:
                for name in ('LAG','LEAD'):
                    for call_arguments in [value,value+',0',value+',2,'+fallback]:
                        lag_check('SELECT '+value+' AS v,'+name+'('+call_arguments+') OVER(ORDER BY '+order+') AS shifted FROM business.'+table+' ORDER BY '+order)
            for name in lag_types:
                table='business.lag_'+name
                base=query('SELECT id,value FROM '+table+' ORDER BY id')
                request='SELECT id,LAG(value) OVER(ORDER BY id),LEAD(value,2) OVER(ORDER BY id) FROM '+table+' ORDER BY id'
                actual=query(request)
                expected=[[row[0],base[i-1][1] if i else None,base[i+2][1] if i+2<len(base) else None] for i,row in enumerate(base)]
                assert actual==expected,(request,actual,expected)
                evidence.append({'sql':request,'rows':len(actual),'oracle':'source positions'})
            dynamic='CASE id WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN -1 ELSE 2 END'
            for name in ('LAG','LEAD'):
                for offset in ['-1','NULL','2147483647','(-2147483648)',dynamic]:
                    lag_check('SELECT id,'+name+'(amount,'+offset+',amount) OVER(PARTITION BY active ORDER BY id) AS shifted FROM business.items ORDER BY id')
            for frame in ['ROWS BETWEEN CURRENT ROW AND CURRENT ROW','RANGE BETWEEN 2 PRECEDING AND CURRENT ROW','GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP']:
                lag_check('SELECT id,LAG(id) OVER w AS previous,LEAD(id) OVER w AS following FROM business.items WINDOW w AS (ORDER BY id '+frame+') ORDER BY id')
            for frame in ['ROWS BETWEEN (-1) PRECEDING AND CURRENT ROW','GROUPS BETWEEN NULL PRECEDING AND CURRENT ROW','RANGE BETWEEN NULL PRECEDING AND CURRENT ROW']:
                lag_check('SELECT LAG(id) OVER(ORDER BY id '+frame+') AS lag FROM business.items',
                          'SELECT LAG(id) OVER(ORDER BY id '+frame.replace('NULL PRECEDING','NULL::BIGINT PRECEDING')+') AS lag FROM business.items',ordered=False)
            lag_check('SELECT id,LAG(amount) OVER w AS previous,SUM(amount) OVER w AS total,ROW_NUMBER() OVER w AS n FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id')
            lag_check('SELECT id,LAG(label,1,NULL) OVER(ORDER BY id) AS previous FROM business.items WHERE false ORDER BY id')
            lag_check('SELECT id,LAG(price,1,NULL) OVER(ORDER BY id) AS previous FROM business.money ORDER BY id')
            lag_check('SELECT id,LEAD(previous) OVER(ORDER BY id) AS following FROM (SELECT id,LAG(amount) OVER(ORDER BY id) AS previous FROM business.items) s ORDER BY id')
            lag_check('SELECT id,LAG(previous) OVER(ORDER BY id) AS previous FROM (SELECT id,LAG(amount) OVER(ORDER BY id) AS previous FROM business.items) s ORDER BY id')
            lag_check('SELECT id,LEAD(following) OVER(ORDER BY id) AS following FROM (SELECT id,LEAD(amount) OVER(ORDER BY id) AS following FROM business.items) s ORDER BY id')
            lag_check('SELECT id,previous FROM (SELECT id,LAG(amount) OVER(ORDER BY id) AS previous FROM business.items) s WHERE id>10 ORDER BY id DESC LIMIT 3')
            lag_check('WITH a AS MATERIALIZED (SELECT active,AVG(id) AS v FROM business.items GROUP BY active) SELECT active,LAG(v,1,CAST(0 AS DOUBLE PRECISION)) OVER(ORDER BY active NULLS FIRST) AS previous FROM a ORDER BY active NULLS FIRST')
            lag_check('WITH a AS MATERIALIZED (SELECT id,id/2 AS v FROM business.items) SELECT id,LEAD(v) OVER(ORDER BY id) AS following FROM a ORDER BY id')
            # Same-spec ties must use one row order for rank and both offsets.
            peer_sql='SELECT id,ROW_NUMBER() OVER w AS n,LAG(id) OVER w AS previous,LEAD(id) OVER w AS following FROM business.items WINDOW w AS (ORDER BY label NULLS FIRST) ORDER BY n'
            peer_rows=query(peer_sql)
            assert len(peer_rows)==23
            for i,row in enumerate(peer_rows):assert row[1:]==[str(i+1),None if i==0 else peer_rows[i-1][0],None if i==22 else peer_rows[i+1][0]],(i,row,peer_rows)
            unordered=query('SELECT id,ROW_NUMBER() OVER() AS n,LAG(id) OVER() AS previous,LEAD(id) OVER() AS following FROM business.items ORDER BY n')
            assert len(unordered)==23
            for i,row in enumerate(unordered):assert row[1:]==[str(i+1),None if i==0 else unordered[i-1][0],None if i==22 else unordered[i+1][0]],(i,row,unordered)
            sql='SELECT id,LAG(amount,$1,$2) OVER(ORDER BY id) AS shifted FROM business.items ORDER BY id'
            query('PREPARE lag_parameters(integer,bigint) AS '+sql)
            for offset,fallback in [('1','-9'),('0','-9'),('-1','-9'),('NULL','-9'),('2','NULL')]:
                lag_check('EXECUTE lag_parameters('+offset+','+fallback+')',sql.replace('$1',offset).replace('$2',fallback))
            query('DEALLOCATE lag_parameters')
            query('PREPARE lag_narrow_frame(bigint) AS SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST($1 AS INTEGER) PRECEDING AND CURRENT ROW) FROM business.items')
            narrow_error=native_oracle('EXECUTE lag_narrow_frame(2147483648)',reference='SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST(2147483648 AS INTEGER) PRECEDING AND CURRENT ROW) AS lag FROM read_parquet('+literal(typed)+')',error=('XX000','out of range'))
            assert 'remote task error' in narrow_error['actual_message'],narrow_error
            evidence.append(narrow_error)
            lag_check('EXECUTE lag_narrow_frame(1)','SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST(1 AS INTEGER) PRECEDING AND CURRENT ROW) AS lag FROM business.items',ordered=False)
            query('DEALLOCATE lag_narrow_frame')
            for i,request in enumerate([
                'SELECT LAG(id) OVER(ORDER BY id) AS previous FROM business.items',
                'SELECT LEAD(label,1,\'missing\') OVER(ORDER BY id) AS following FROM business.items',
                'SELECT LAG(price) OVER(ORDER BY id) AS previous FROM business.money',
            ]):
                _,fields=lag_check(request,ordered=False);statement=('lag_schema'+str(i)).encode();portal=('lag_portal'+str(i)).encode()
                client.socket.sendall(packet(b'P',statement+b'\0'+request.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors and lag_fields(desc)==fields,(request,errors)
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors and lag_fields(desc)==fields,(request,errors)
                client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z');schemas.append(fields)
            for request in [
                'SELECT LAG(SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items',
                'SELECT LEAD(label,1,SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items',
                'SELECT LAG(id,MOD(id,0)) OVER(ORDER BY id) FROM business.items',
            ]:
                evidence.append(native_baseline(request,ordered=False))
            sql='SELECT LAG(id) OVER w,SUM(id) OVER w FROM business.items WINDOW w AS (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)'
            wanted=[(None if i==0 else str(i-1),str(sum(range(max(0,i-1),i+1)))) for i in range(23)]
            assert Counter(map(tuple,query(sql)))==Counter(wanted),sql
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader; SET ROLE lemo_reader')
            query('PREPARE lag_acl AS SELECT LAG(id) OVER(ORDER BY id) FROM business.items')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.lag(anyelement) FROM PUBLIC; SET ROLE lemo_reader')
            failed('EXECUTE lag_acl','42501');query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC; DEALLOCATE lag_acl; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            bound=query('SELECT pg_catalog.lemo_compile('+literal(peer_sql)+')')[0][0];(root/'lag-lead.bound').write_text(bound)
            assert_native_wire_composition(bound)
            (root/'lag-lead-acceptance.json').write_text(json.dumps({'checks':evidence,'same_spec_peer_order':True,'describe_checks':schemas,'fallible_argument_errors':True,'function_acl_cached_revoke':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')

            print('PASS resident LAG/LEAD: '+str(len(evidence))+' SQL comparisons, types, NULLs, dynamic offsets/defaults, shared peers, parameters, Describe and ACL',flush=True)
            return
        if args.case in (None,'distinct-on'):
            evidence=[]
            queries=[
                'SELECT DISTINCT ON(k) k,tag,r FROM business.using_right ORDER BY k NULLS LAST,r DESC',
                'SELECT DISTINCT ON(k) k,r,-r AS negative FROM business.using_right ORDER BY k DESC NULLS FIRST,r DESC',
                'SELECT DISTINCT ON(k) tag,r FROM business.using_right ORDER BY k NULLS FIRST,r DESC',
                'SELECT DISTINCT ON(tag,k) k,tag,r FROM business.using_right ORDER BY k DESC NULLS LAST,tag NULLS FIRST,r DESC',
                'SELECT DISTINCT ON(k) k FROM business.using_right ORDER BY k,r DESC',
                'SELECT DISTINCT ON(k) k,r FROM business.using_right WHERE false ORDER BY k,r',
                'SELECT DISTINCT ON(k) k,l FROM business.using_left ORDER BY k,l DESC',
                'SELECT DISTINCT ON(active) active,id,amount FROM business.items ORDER BY active NULLS FIRST,id DESC LIMIT 2 OFFSET 1',
                'SELECT id,n FROM (SELECT DISTINCT ON(active) active,id,ROW_NUMBER() OVER(PARTITION BY active ORDER BY id DESC) AS n FROM business.items ORDER BY active NULLS FIRST,id) s ORDER BY id DESC',
                'SELECT DISTINCT ON(active) active,id,SUM(amount) AS total FROM business.items GROUP BY active,id ORDER BY active NULLS FIRST,id DESC',
                'SELECT DISTINCT ON(LOWER(tag)) LOWER(tag) AS key,r FROM business.using_right ORDER BY LOWER(tag) NULLS LAST,r DESC',
                'SELECT DISTINCT ON(k/2) k/2 AS key,r FROM business.using_right ORDER BY k/2 NULLS FIRST,r DESC',
                'SELECT * FROM (SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC LIMIT 3) s WHERE r>=100 ORDER BY k DESC',
                'SELECT DISTINCT ON(k) k,r FROM (SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC) s ORDER BY k,r DESC',
                'WITH j AS MATERIALIZED (SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC) SELECT a.k,a.r,b.r AS other FROM j a JOIN j b USING(k) ORDER BY a.k',
                '(SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC) UNION ALL (SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r) ORDER BY k NULLS LAST,r',
                'SELECT DISTINCT ON(k) k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) ORDER BY k NULLS LAST,l NULLS FIRST,r DESC NULLS LAST',
                'SELECT DISTINCT ON(1+1) k,r FROM business.using_right ORDER BY 1+1,r DESC NULLS LAST',
                'SELECT DISTINCT ON(k) k AS same,r AS same FROM business.using_right ORDER BY k,r DESC',
                'SELECT DISTINCT ON(k) k,r FROM business.using_right WHERE k=1 ORDER BY k,r DESC',
                'SELECT DISTINCT ON(CAST(k AS DECIMAL(12,2))) CAST(k AS DECIMAL(12,2)) AS key,r FROM business.using_right ORDER BY CAST(k AS DECIMAL(12,2)),r DESC',
                'SELECT DISTINCT ON(k) k,UPPER(tag) AS label FROM business.using_right ORDER BY k,r DESC',
                'SELECT DISTINCT k,tag FROM business.using_right ORDER BY k NULLS FIRST,tag NULLS FIRST',
            ]
            def distinct_fields(description):
                offset=2;fields=[]
                for _ in range(struct.unpack('!H',description[:2])[0]):
                    end=description.index(b'\0',offset);name=description[offset:end].decode();offset=end+1
                    _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18
                    fields.append((name,oid,typmod))
                return fields
            def distinct_check(sql,oracle=None):
                reference=(oracle or sql).replace('business.','')
                db.execute('CREATE OR REPLACE VIEW items AS SELECT * FROM read_parquet('+literal(typed)+')')
                expected=db.execute(reference);names=[column[0] for column in expected.description];kinds=[str(column[1]) for column in expected.description];wanted=expected.fetchall()
                rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
                assert [name for name,_,_ in distinct_fields(desc)]==names,(sql,distinct_fields(desc),names)
                def normalize(values):
                    return tuple(None if value is None else ('t' if value in (True,'t') else 'f') if kind=='BOOLEAN' else str(value) if kind in ('VARCHAR','DATE') else Decimal(str(value)) for value,kind in zip(values,kinds))
                assert [normalize(row) for row in rows]==[normalize(row) for row in wanted],(sql,rows,wanted)
                evidence.append({'sql':sql,'rows':rows,'fields':distinct_fields(desc)})
            for sql in queries:distinct_check(sql)
            assert query('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k NULLS LAST,r DESC')==[['1','101'],['2','200'],['3','300'],['6','600'],[None,'300']]
            # Without ORDER BY or with ties the chosen row is unspecified, but
            # each output must be an actual input row, once per NULL-safe key.
            rows=query('SELECT DISTINCT ON(k) k,r FROM business.using_right')
            assert len(rows)==5 and len({row[0] for row in rows})==5 and all(tuple(row) in {('1','100'),('1','101'),('2','200'),('3','300'),('6','600'),(None,'300')} for row in rows),rows
            rows=query('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k')
            assert rows[0] in [['1','100'],['1','101']] and rows[1:]==[['2','200'],['3','300'],['6','600'],[None,'300']],rows
            schemas=[]
            for index,sql in enumerate([queries[2],queries[8],queries[18]]):
                rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors);fields=distinct_fields(desc)
                statement=('distinct_schema'+str(index)).encode();portal=('distinct_portal'+str(index)).encode()
                client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);assert distinct_fields(desc)==fields,(sql,fields,distinct_fields(desc))
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                actual,errors,desc,_=client.read_until(b'Z');assert not errors and actual==rows and distinct_fields(desc)==fields,(sql,actual,rows,errors)
                client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
                schemas.append({'sql':sql,'fields':fields})
            query('PREPARE distinct_parameter(bigint) AS SELECT DISTINCT ON(k) k,r FROM business.using_right WHERE r>=$1 ORDER BY k,r DESC')
            for value in ['101','300','NULL']:
                distinct_check('EXECUTE distinct_parameter('+value+')','SELECT DISTINCT ON(k) k,r FROM using_right WHERE r>='+value+' ORDER BY k,r DESC')
            query('DEALLOCATE distinct_parameter')
            failed('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY r,k','42P10')
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(k,r) ON business.using_right TO lemo_reader; SET ROLE lemo_reader')
            distinct_check('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC')
            failed('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,tag','42501')
            query('PREPARE distinct_acl AS SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC')
            query('RESET ROLE; REVOKE SELECT(r) ON business.using_right FROM lemo_reader; SET ROLE lemo_reader')
            failed('EXECUTE distinct_acl','42501')
            query('DEALLOCATE distinct_acl; RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            for index in [0,2,13,15]:
                (root/('distinct-on-'+str(index)+'.bound')).write_text(query('SELECT pg_catalog.lemo_compile('+literal(queries[index])+')')[0][0])
            (root/'distinct-on-acceptance.json').write_text(json.dumps({'checks':evidence,'describe_checks':schemas,'column_acl_and_cached_revoke':True,'unordered_and_tied_row_membership_checked':True,'independent_winners_checked':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')
            print('PASS resident DISTINCT ON: '+str(len(evidence))+' ordered SQL comparisons, NULLs/duplicates, hidden keys, whole-row winners and nesting',flush=True)
            if args.case=='distinct-on':return
        if args.case in (None,'rank-frames'):
            evidence=[]
            frames=[
                'ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING',
                'ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING',
                'ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING',
                'RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING',
                'GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING',
                'ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW',
                'GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP',
                'RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES',
                'ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE NO OTHERS',
            ]
            for frame in frames:
                spec='PARTITION BY active ORDER BY id '+frame
                sql='SELECT id,RANK() OVER w AS r,DENSE_RANK() OVER w AS d,ROW_NUMBER() OVER w AS n FROM business.items WINDOW w AS ('+spec+') ORDER BY id'
                expected=[[str(value) for value in row] for row in db.execute('SELECT id,RANK() OVER w,DENSE_RANK() OVER w,ROW_NUMBER() OVER w FROM read_parquet('+literal(typed)+') WINDOW w AS (PARTITION BY active ORDER BY id) ORDER BY id').fetchall()]
                assert query(sql)==expected,(sql,query(sql),expected)
                evidence.append(sql)
            for frame in [frames[0],frames[4],frames[5],frames[6],frames[7]]:
                sql='SELECT id,RANK() OVER w,DENSE_RANK() OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST '+frame+') ORDER BY id'
                expected=[[str(value) for value in row] for row in db.execute('SELECT id,RANK() OVER w,DENSE_RANK() OVER w FROM read_parquet('+literal(typed)+') WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST) ORDER BY id').fetchall()]
                assert query(sql)==expected,(sql,query(sql),expected)
                evidence.append(sql)
            query('PREPARE rank_frame_parameters(bigint,bigint) AS SELECT id,ROW_NUMBER() OVER(ORDER BY id ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING) FROM business.items ORDER BY id')
            for parameters in ['2,1','0,0','-1,1','NULL,NULL']:
                assert query('EXECUTE rank_frame_parameters('+parameters+')')==[[str(i),str(i+1)] for i in range(23)],parameters
            query('DEALLOCATE rank_frame_parameters')
            # Ranking still ignores its frame; same-spec SUM uses the supported RANGE.
            sql='SELECT RANK() OVER w,SUM(id) OVER w FROM business.items WINDOW w AS (ORDER BY id '+frames[3]+')'
            wanted=[(str(i+1),str(sum(range(max(0,i-2),min(23,i+2))))) for i in range(23)]
            assert Counter(map(tuple,query(sql)))==Counter(wanted),sql;evidence.append(sql)
            for frame in [frames[4],frames[5]]:
                sql='SELECT id,RANK() OVER w,SUM(id) OVER w FROM business.items WINDOW w AS (ORDER BY id '+frame+') ORDER BY id'
                wanted=[[None if v is None else str(v) for v in row] for row in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
                assert query(sql)==wanted,sql;evidence.append(sql)
            sql='SELECT NTILE(2) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items'
            assert Counter(map(tuple,query(sql)))==Counter((str(1 if i<12 else 2),) for i in range(23)),sql;evidence.append(sql)
            rank_frame_sql='SELECT RANK() OVER(ORDER BY id ROWS BETWEEN (1/0) PRECEDING AND CURRENT ROW) FROM business.items'
            assert query(rank_frame_sql+' LIMIT 0')==[]
            rank_frame_error=native_baseline(rank_frame_sql)
            assert rank_frame_error['sqlstate']=='XX000' and rank_frame_error['message']=='out of range',rank_frame_error
            (root/'rank-frames-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_values':['2,1','0,0','-1,1','NULL,NULL'],'range_offset_results_checked':True,'mixed_group_exclusion':True,'constant_error_preserved':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS resident pure ranking frames: '+str(len(evidence))+' SQL comparisons, peers, parameters and mixed-aggregate/error fences',flush=True)
            if args.case=='rank-frames':return
        if args.case in (None,'join-using'):
            using_queries=[];evidence=[]
            def using_fields(description):
                offset=2;fields=[]
                for _ in range(struct.unpack('!H',description[:2])[0]):
                    end=description.index(b'\0',offset);name=description[offset:end].decode();offset=end+1
                    _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18
                    fields.append((name,oid,typmod))
                return fields
            def check_using(sql,oracle=None):
                # PG orders merged columns by the USING list. DuckDB instead
                # retains their left-input order, so select the PG order explicitly.
                if oracle is None and sql.startswith('SELECT *') and sql.endswith('USING(tag,k)'):
                    oracle=sql.replace('SELECT *','SELECT tag,k,l,r',1)
                # PG admits a NATURAL join with no common names; DuckDB does not.
                if oracle is None and 'NATURAL JOIN (SELECT k AS other,x' in sql:
                    oracle=sql.replace('NATURAL JOIN','CROSS JOIN',1)
                if oracle is None and 'NATURAL FULL JOIN (SELECT k AS other,x' in sql:
                    oracle=sql.replace('NATURAL FULL JOIN','FULL JOIN',1)+' ON true'
                if oracle is None and ' j ON t.k=j.k' in sql:
                    oracle=sql.replace('(business.using_left a FULL JOIN business.using_right b USING(k)) j',
                                       '(SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k)) j')
                # DuckDB 2.0 uniquifies duplicate names on a joined-table alias;
                # PG preserves them. This unused alias must not alter the oracle.
                if oracle is None and sql.endswith(') AS joined'):oracle=sql.removesuffix(' AS joined')
                expected=db.execute((oracle or sql).replace('business.',''))
                columns=[(column[0],str(column[1])) for column in expected.description]
                wanted=expected.fetchall();rows,errors,description,_=client.query(sql)
                assert not errors,(sql,errors)
                fields=using_fields(description)
                assert [name for name,_,_ in fields]==[name for name,_ in columns],(sql,fields,columns)
                if sql.startswith('SELECT * FROM business.using_left a ') and sql.endswith(('USING(k)','USING(tag,k)','business.using_right b')):
                    assert next(oid for name,oid,_ in fields if name=='k')==20,(sql,fields)
                def normalized(values):
                    return tuple(None if value is None else
                                 ('t' if value in (True,'t') else 'f') if kind=='BOOLEAN' else
                                 str(value) if kind in ('VARCHAR','DATE') else Decimal(str(value))
                                 for value,(_,kind) in zip(values,columns))
                assert Counter(map(normalized,rows))==Counter(map(normalized,wanted)),(sql,rows,wanted)
                evidence.append({'sql':sql,'oracle':oracle,'fields':fields,'rows':len(rows)})
            for join in ('INNER','LEFT','RIGHT','FULL'):
                using_queries.extend([
                    'SELECT * FROM business.using_left a '+join+' JOIN business.using_right b USING(k)',
                    'SELECT * FROM business.using_left a '+join+' JOIN business.using_right b USING(tag,k)',
                    'SELECT * FROM business.using_left a NATURAL '+join+' JOIN business.using_right b',
                    'SELECT k,a.k AS left_key,b.k AS right_key,l,r FROM business.using_left a '+join+' JOIN business.using_right b USING(k)',
                    'SELECT * FROM (business.using_left '+join+' JOIN business.using_right USING(k)) AS joined',
                    'SELECT * FROM (SELECT * FROM business.using_left WHERE false) a '+join+' JOIN business.using_right b USING(k)',
                    'SELECT * FROM business.using_left a '+join+' JOIN (SELECT * FROM business.using_right WHERE false) b USING(k)',
                ])
            using_queries.extend([
                'SELECT * FROM business.using_left a JOIN business.using_left b USING(k,tag,l)',
                'SELECT * FROM business.using_left a NATURAL FULL JOIN business.using_left b',
                'SELECT * FROM business.using_left a NATURAL JOIN (SELECT k AS other,x FROM business.using_third) b',
                'SELECT * FROM business.using_left a NATURAL FULL JOIN (SELECT k AS other,x FROM business.using_third WHERE false) b',
                'SELECT * FROM business.using_left a FULL JOIN business.using_right b USING(k) FULL JOIN business.using_third c USING(k)',
                'SELECT j.k,t.x,j.l,j.r FROM business.using_third t LEFT JOIN (business.using_left a FULL JOIN business.using_right b USING(k)) j ON t.k=j.k',
                'SELECT * FROM (SELECT k/2 AS k,l FROM business.using_left) a FULL JOIN (SELECT k/2 AS k,r FROM business.using_right) b USING(k) FULL JOIN business.using_third c USING(k)',
                'SELECT k,l,r FROM (SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) ORDER BY k NULLS LAST,l,r LIMIT 5) s ORDER BY k NULLS LAST,l,r',
                'SELECT k,COUNT(*) AS n,SUM(l) AS total FROM business.using_left a FULL JOIN business.using_right b USING(k) GROUP BY k HAVING COUNT(*)>1',
                'WITH j AS MATERIALIZED (SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k)) SELECT a.k,a.l,b.r FROM j a JOIN j b USING(k)',
                'SELECT k,ROW_NUMBER() OVER(PARTITION BY k ORDER BY l,r) AS n FROM business.using_left a FULL JOIN business.using_right b USING(k)',
                'SELECT * FROM (SELECT CAST(k AS DECIMAL(12,2)) AS k,l FROM business.using_left) a FULL JOIN (SELECT CAST(k AS DECIMAL(15,3)) AS k,r FROM business.using_right) b USING(k)',
                'SELECT * FROM (SELECT k/2 AS k,l FROM business.using_left) a FULL JOIN (SELECT k/2 AS k,r FROM business.using_right) b USING(k)',
                'SELECT * FROM (SELECT k,AVG(l) AS v FROM business.using_left GROUP BY k) a FULL JOIN (SELECT k,AVG(r) AS v FROM business.using_right GROUP BY k) b USING(k)',
                'SELECT * FROM (SELECT k,AVG(l) AS v FROM business.using_left WHERE k>999 GROUP BY k) a FULL JOIN (SELECT k,AVG(r) AS v FROM business.using_right GROUP BY k) b USING(k)',
                'SELECT * FROM (SELECT AVG(l) AS k FROM business.using_left GROUP BY k) a FULL JOIN (SELECT r/10 AS k FROM business.using_right) b USING(k)',
                'SELECT * FROM (SELECT CAST(k/2 AS BIGINT) AS k,l FROM business.using_left) a FULL JOIN business.using_right b USING(k)',
                'SELECT * FROM (SELECT k,l FROM business.using_left WHERE false) a FULL JOIN (SELECT k,r FROM business.using_right WHERE false) b USING(k)',
            ])
            for sql in using_queries:check_using(sql)
            check_using('SELECT keys.k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) AS keys',
                        'SELECT k,l,r FROM using_left a FULL JOIN using_right b USING(k)')
            # Describe must agree before execution, including merged key coercions.
            schema_evidence=[]
            for index,sql in enumerate([
                'SELECT * FROM business.using_left a FULL JOIN business.using_right b USING(tag,k)',
                'SELECT * FROM (SELECT k/2 AS k,l FROM business.using_left) a FULL JOIN business.using_right b USING(k)',
                'SELECT * FROM (SELECT AVG(l) AS k FROM business.using_left GROUP BY k) a FULL JOIN business.using_right b USING(k)',
            ]):
                _,errors,desc,_=client.query(sql);assert not errors,(sql,errors);fields=using_fields(desc)
                assert next(oid for name,oid,_ in fields if name=='k')==(20 if index==0 else 701),(sql,fields)
                statement=('using_schema'+str(index)).encode();portal=('using_portal'+str(index)).encode()
                client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);assert using_fields(desc)==fields,(sql,using_fields(desc),fields)
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);assert using_fields(desc)==fields,(sql,using_fields(desc),fields)
                client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
                schema_evidence.append({'sql':sql,'fields':fields})
            # An independent bag checks unmatched keys, input NULLs and 2x2 duplicates.
            assert Counter(map(tuple,query('SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k)')))==Counter([
                ('1','10','100'),('1','10','100'),('1','10','101'),('1','10','101'),('2','20','200'),
                (None,'30',None),(None,None,'300'),('3',None,'300'),('4','40',None),('6','60','600')])
            failed('SELECT * FROM business.using_left a JOIN business.using_right b USING(missing)','42703')
            failed('SELECT * FROM business.using_left a JOIN business.using_right b USING(k,k)','42701')
            failed('SELECT * FROM (SELECT k,k FROM business.using_left) a JOIN business.using_right b USING(k)','42702')
            query('PREPARE using_parameter(integer) AS SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) WHERE k>=$1')
            check_using('EXECUTE using_parameter(3)','SELECT k,l,r FROM using_left a FULL JOIN using_right b USING(k) WHERE k>=3')
            check_using('EXECUTE using_parameter(NULL)','SELECT k,l,r FROM using_left a FULL JOIN using_right b USING(k) WHERE k>=NULL')
            query('DEALLOCATE using_parameter')
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(k) ON business.using_left,business.using_right TO lemo_reader')
            query('SET ROLE lemo_reader')
            check_using('SELECT k FROM business.using_left a FULL JOIN business.using_right b USING(k)')
            failed('SELECT k,l FROM business.using_left a FULL JOIN business.using_right b USING(k)','42501')
            query('PREPARE using_acl AS SELECT k FROM business.using_left a NATURAL JOIN (SELECT k FROM business.using_right) b')
            query('RESET ROLE; REVOKE SELECT(k) ON business.using_right FROM lemo_reader; SET ROLE lemo_reader')
            failed('EXECUTE using_acl','42501')
            query('DEALLOCATE using_acl; RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            (root/'join-using-acceptance.json').write_text(json.dumps({'checks':evidence,'describe_checks':schema_evidence,'column_acl_and_cached_revoke':True,'independent_full_join_bag':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')
            print('PASS resident JOIN USING/NATURAL: '+str(len(evidence))+' SQL comparisons, labels/types, NULLs, duplicates, aliases, nesting and parameters',flush=True)
            if args.case=='join-using':return
        if args.case=='shuffle':
            queries=[
                ('window','SELECT id,SUM(amount) OVER(PARTITION BY active) AS total FROM business.items ORDER BY id'),
                ('window','SELECT id,COUNT(*) OVER(PARTITION BY ABS(id%3),day ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM business.items ORDER BY id'),
                ('window','SELECT id,SUM(amount) OVER w AS total,DENSE_RANK() OVER w AS r FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY id'),
                ('global-window','SELECT id,SUM(amount) OVER() AS total FROM business.items ORDER BY id'),
                ('outer','SELECT a.id AS a_id,b.id AS b_id FROM business.items a FULL JOIN business.items b ON a.id=b.id AND a.active IS NOT DISTINCT FROM b.active ORDER BY a_id NULLS FIRST,b_id NULLS FIRST'),
                ('outer','SELECT a.id AS a_id,b.id AS b_id FROM business.items a RIGHT JOIN business.items b ON a.id=b.id AND a.id>b.id ORDER BY a_id NULLS FIRST,b_id NULLS FIRST'),
                ('computed-outer','SELECT a.id AS a_id,b.id AS b_id FROM business.items a LEFT JOIN business.items b ON LOWER(a.label)=LOWER(b.label) AND a.active IS NOT DISTINCT FROM b.active ORDER BY a_id NULLS FIRST,b_id NULLS FIRST'),
                ('computed-outer','SELECT a.id AS a_id,b.id AS b_id FROM business.items a FULL JOIN business.items b ON LOWER(a.label)=LOWER(b.label) ORDER BY a_id NULLS FIRST,b_id NULLS FIRST'),
                ('semi','SELECT a.id FROM business.items a WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id AND b.id<3) ORDER BY a.id'),
                ('anti','SELECT a.id FROM business.items a WHERE NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id AND b.id<3) ORDER BY a.id'),
                ('residual-semi','SELECT a.id FROM business.items a WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND b.amount>a.amount) ORDER BY a.id'),
                ('residual-anti','SELECT a.id FROM business.items a WHERE NOT EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND b.amount>a.amount) ORDER BY a.id'),
                ('mark','SELECT id,id IN(SELECT id FROM business.items WHERE active),id NOT IN(SELECT id FROM business.items WHERE active) FROM business.items ORDER BY id'),
                ('sets','SELECT active,label FROM business.items INTERSECT ALL SELECT active,label FROM business.items WHERE id<10 ORDER BY active NULLS FIRST,label NULLS LAST'),
                ('sets','SELECT active,label FROM business.items EXCEPT ALL SELECT active,label FROM business.items WHERE id<10 ORDER BY active NULLS FIRST,label NULLS LAST'),
                ('grouping','SELECT active,label,SUM(amount),COUNT(*),GROUPING(active,label) AS g FROM business.items GROUP BY GROUPING SETS((active,label),(active),(),(active,label),()) ORDER BY g,active NULLS FIRST,label NULLS FIRST'),
                ('grouped-distinct','SELECT active,label,COUNT(DISTINCT id),SUM(amount) FROM business.items GROUP BY active,label ORDER BY active NULLS FIRST,label NULLS FIRST'),
                ('grouped-statistics','SELECT active,label,VAR_POP(id),CORR(id,amount) FROM business.items GROUP BY active,label ORDER BY active NULLS FIRST,label NULLS FIRST'),
                ('empty-window','SELECT id,SUM(amount) OVER(PARTITION BY active) FROM business.items WHERE id<0 ORDER BY id'),
                ('empty-sort','SELECT id,label FROM business.items WHERE id<0 ORDER BY label,id'),
                ('range','SELECT id FROM business.items ORDER BY amount DESC NULLS FIRST,id'),
            ]
            for table,field in [('real_numbers','value'),('date_values','day'),('small_numbers','value'),('money','price'),('items','label'),('items','active')]:
                for descending in (False,True):
                    queries.append(('range','SELECT id,'+field+' FROM business.'+table+' ORDER BY '+field+(' DESC NULLS FIRST' if descending else ' ASC NULLS LAST')+',id'))
            mapping={'items':typed,'money':money,'small_numbers':small_file,'real_numbers':real_file,'date_values':dates_file}
            evidence=[]
            for label,sql in queries:
                oracle=sql
                for table,path in mapping.items():oracle=oracle.replace('business.'+table,'read_parquet('+literal(path)+')')
                if label in ('residual-semi','residual-anti'):
                    records=db.execute('SELECT id,amount,active FROM read_parquet('+literal(typed)+')').fetchall()
                    def matches(a,b):return a[2] is not None and b[2] is not None and a[2]==b[2] and a[1] is not None and b[1] is not None and b[1]>a[1]
                    expected=[(a[0],) for a in records if any(matches(a,b) for b in records)==(label=='residual-semi')]
                    expected.sort()
                else:expected=db.execute(oracle).fetchall()
                actual=query(sql)
                if label=='grouped-statistics':
                    # PG CORR returns NULL for an empty pair domain or zero variance.
                    expected=[row[:-1]+(None if isinstance(row[-1],float) and math.isnan(row[-1]) else row[-1],) for row in expected]
                assert len(actual)==len(expected),(sql,actual,expected)
                for row,wanted in zip(actual,expected):
                    for value,reference in zip(row,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):
                            assert value is not None,(sql,row,wanted)
                            observed=float(value)
                            assert (math.isnan(observed) and math.isnan(reference)) or observed==reference or math.isclose(observed,reference,rel_tol=1e-6,abs_tol=1e-12),(sql,value,reference)
                        elif isinstance(reference,(int,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
                saved=root/('shuffle-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                command=['--native-query',saved,'--partitions','3']
                for table,path in mapping.items():command.extend(['--shared-table',table+'='+str(path)])
                physical=explain_native(command);plan_file=saved.with_suffix('.txt');plan_file.write_text(physical)
                if label=='window':assert 'complete keyed domains after typed composite partition-key Project' in physical,(sql,physical)
                if label=='computed-outer':assert 'Hash shuffle co-locates complete matching domains' in physical or 'composite equi-key Shuffle' in physical,(sql,physical)
                if label=='range':assert 'Range Shuffle' in physical,(sql,physical)
                evidence.append({'kind':label,'sql':sql,'rows':len(actual),'physical_plan':str(plan_file),'oracle':'manual-row-existence' if label in ('residual-semi','residual-anti') else 'DuckDB/PG documented contract'})
            rows,errors,_,_=client.query('SELECT id FROM business.items ORDER BY MOD(1,id-id)')
            assert not rows and errors and 'zero' in errors[0]['M'].lower(),(rows,errors)
            assert query('SELECT COUNT(*) FROM business.items')==[['23']]
            (root/'shuffle-acceptance.json').write_text(json.dumps({'cases':evidence,'partitions':3,'workers':[worker_endpoint,peer_endpoint],'sort_key_error_before_results':True},indent=2)+'\n')
            print('PASS typed Hash/Range Shuffle, keyed windows/outer/semi/anti/sets/grouping and ordered PG delivery',root);return
        if args.case in ('builtin-permissions','builtin-permission-probe'):
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            checks=[('lower(text)','LOWER(label)'),('abs(integer)','ABS(id)'),('sum(integer)','SUM(id)'),('avg(integer)','AVG(id)'),
                    ('bool_and(boolean)','BOOL_AND(active)'),('var_pop(integer)','VAR_POP(id)'),('count()','COUNT(*)'),
                    ('row_number()','ROW_NUMBER() OVER(ORDER BY id)'),('int4pl(integer,integer)','id+1'),('int4div(integer,integer)','id/2'),
                    ('int4eq(integer,integer)','id IN (1,2)'),('int8(integer)','CAST(id AS BIGINT)'),('textlike(text,text)',"label LIKE '你%'"),
                    ('extract(text,date)','EXTRACT(year FROM day)')]
            evidence=[]
            for index,(signature,expression) in enumerate(checks):
                sql='SELECT '+expression+' AS v FROM business.items';name='acl_'+str(index)
                query('SET ROLE lemo_reader');baseline=query(sql);query('PREPARE '+name+' AS '+sql)
                assert Counter(map(tuple,query('EXECUTE '+name)))==Counter(map(tuple,baseline));query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+signature+' FROM PUBLIC');query('SET ROLE lemo_reader')
                observed=[]
                for request in (sql,'EXECUTE '+name):
                    rows,errors,_,_=client.query(request);observed.append({'cached':request.startswith('EXECUTE'),'rows':len(rows),'state':errors[0]['C'] if errors else None})
                    if args.case=='builtin-permissions':assert not rows and errors and errors[0]['C']=='42501',(signature,request,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+signature+' TO PUBLIC');query('SET ROLE lemo_reader')
                assert Counter(map(tuple,query('EXECUTE '+name)))==Counter(map(tuple,baseline));query('DEALLOCATE '+name);query('RESET ROLE')
                evidence.append({'function':signature,'denied':observed,'restored':True})
            proxy_checks=[]
            if args.case=='builtin-permissions':
                for index,(signature,expression) in enumerate([
                    ('float8div(double precision,double precision)','id/2'),('float8(numeric)','AVG(id)'),
                    ('int4(numeric)','EXTRACT(year FROM day)'),('count()','AVG(id)')]):
                    sql='SELECT v FROM (SELECT '+expression+' AS v FROM business.items) nested';name='proxy_'+str(index)
                    query('SET ROLE lemo_reader');baseline=query(sql);query('PREPARE '+name+' AS '+sql);query('RESET ROLE')
                    query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+signature+' FROM PUBLIC');query('SET ROLE lemo_reader')
                    assert Counter(map(tuple,query(sql)))==Counter(map(tuple,baseline))
                    assert Counter(map(tuple,query('EXECUTE '+name)))==Counter(map(tuple,baseline))
                    explicit=['CAST(id AS DOUBLE PRECISION)/2.0','CAST(AVG(id) AS DOUBLE PRECISION)','CAST(EXTRACT(year FROM day) AS INTEGER)','COUNT(*)'][index]
                    rows,errors,_,_=client.query('SELECT '+explicit+' AS v FROM business.items')
                    assert not rows and errors and errors[0]['C']=='42501',(signature,explicit,rows,errors)
                    query('RESET ROLE')
                    query('GRANT EXECUTE ON FUNCTION pg_catalog.'+signature+' TO PUBLIC');query('SET ROLE lemo_reader');query('DEALLOCATE '+name);query('RESET ROLE')
                    proxy_checks.append({'implementation_only_function':signature,'nested_query':sql,'allowed':True})
                nested=["SELECT v FROM (SELECT LOWER(label) AS v FROM business.items) s",
                        "WITH s AS (SELECT LOWER(label) AS v FROM business.items) SELECT v FROM s",
                        "SELECT (SELECT LOWER(b.label) FROM business.items b WHERE b.id=1) AS v FROM business.items a WHERE a.id=1"]
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.lower(text) FROM PUBLIC');query('SET ROLE lemo_reader')
                for sql in nested:
                    rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.lower(text) TO PUBLIC')
                query('SET ROLE lemo_reader')
                query('BEGIN READ ONLY; DECLARE acl_cursor NO SCROLL CURSOR FOR SELECT id/2 AS v FROM business.items ORDER BY id')
                assert query('FETCH FORWARD 2 FROM acl_cursor')==[['0'],['0.5']]
                query('CLOSE acl_cursor; COMMIT');query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.lower(text) FROM PUBLIC');query('SET ROLE lemo_reader')
                query('BEGIN READ ONLY')
                rows,errors,_,_=client.query('DECLARE denied_cursor NO SCROLL CURSOR FOR SELECT LOWER(label) AS v FROM business.items')
                assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                query('ROLLBACK');query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.lower(text) TO PUBLIC')
                # Force PG nodeToString/stringToNode on a Query that carries
                # a nonempty OidList, beyond in-memory prepared-plan copying.
                query('CREATE VIEW public.acl_snapshot AS SELECT LOWER(label) AS v FROM business.items')
                view=query("SELECT pg_catalog.pg_get_viewdef('public.acl_snapshot'::regclass,true)")
                assert view and 'lower' in view[0][0].lower() and 'label' in view[0][0].lower(),view
                query('DROP VIEW public.acl_snapshot')
            (root/(args.case+'-acceptance.json')).write_text(json.dumps({'checks':evidence,'implementation_only_checks':proxy_checks,'query_serialization_checked':args.case=='builtin-permissions','workers':[worker_endpoint,peer_endpoint],'partitions':3,'probe_only':args.case.endswith('probe')},indent=2)+'\n')
            print(('RECORDED ' if args.case.endswith('probe') else 'PASS ')+args.case+' original/cached function execution privilege checks',flush=True)
            return
        if args.case=='computed-join':
            source="(SELECT id,CASE id WHEN 1 THEN 'Aa' WHEN 2 THEN 'aA' WHEN 3 THEN '' WHEN 4 THEN '😀é' ELSE label END AS s,active FROM business.items)"
            predicates=[('LOWER(a.s)=LOWER(b.s)',True),('LOWER(a.s)=b.s',True),('a.s=LOWER(b.s)',True),('LOWER(a.s) IS NOT DISTINCT FROM LOWER(b.s)',True),('LEFT(a.s,1)=LEFT(b.s,1) AND a.id>b.id',False),('LOWER(a.s)=LOWER(b.s) AND a.id>b.id',True),('COALESCE(a.active,FALSE)=COALESCE(b.active,FALSE)',True),('CAST(a.id AS BIGINT)=CAST(b.id AS BIGINT)',True),('CAST(a.id AS BIGINT) IS NOT DISTINCT FROM CAST(b.id AS BIGINT)',True),('CAST(a.id AS SMALLINT)=CAST(b.id AS SMALLINT)',False),('CAST(a.id AS SMALLINT) IS NOT DISTINCT FROM CAST(b.id AS SMALLINT)',False),('LOWER(a.s)=LOWER(b.s) OR a.id=b.id',False)]
            evidence=[]
            for predicate,safe_key in predicates:
                sql='SELECT a.id AS a,b.id AS b FROM '+source+' a JOIN '+source+' b ON '+predicate+' WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id'
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()];actual=query(sql)
                assert actual==expected,(sql,actual,expected)
                bound=root/('computed-'+str(len(evidence))+'.bound');bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                for strategy in ['auto','shuffle','broadcast-right'] if safe_key else ['auto']:
                    described=explain_native(['--native-query',bound,'--shared-table','items='+str(typed),'--partitions','3','--join-strategy',strategy])
                    exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                    hashes=sum(row[row.index('kind')+1]=='0' for row in exchanges);broadcasts=sum(row[row.index('kind')+1]=='1' for row in exchanges)
                    if safe_key:
                        assert hashes+broadcasts>0,(predicate,strategy,described)
                        if strategy=='shuffle':
                            assert hashes>0 and broadcasts==0,(predicate,strategy,described)
                        elif strategy=='broadcast-right':
                            assert broadcasts==1,(predicate,strategy,described)
                    if safe_key:
                        job=root/('computed-execution-'+str(len(evidence)))
                        output=execute_native(job,['--native-query',bound,'--partitions','3','--join-strategy',strategy])
                        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                        observed=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                        assert [[None if v is None else str(v) for v in row] for row in observed]==expected,(predicate,strategy,observed,expected)
                    path=root/('computed-physical-'+str(len(evidence))+'.txt');path.write_text(described)
                    evidence.append({'sql':sql,'strategy':strategy,'safe_key':safe_key,'hash_exchanges':hashes,'broadcast_exchanges':broadcasts,'plan':str(path)})
            boundaries=[]
            for join_kind in ['LEFT JOIN','RIGHT JOIN','FULL JOIN']:
                sql='SELECT a.id AS a,b.id AS b FROM '+source+' a '+join_kind+' '+source+' b ON LOWER(a.s)=LOWER(b.s) AND a.id>b.id ORDER BY a.id NULLS LAST,b.id NULLS LAST'
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()
                assert query(sql)==[[None if v is None else str(v) for v in row] for row in expected],sql
                boundaries.append(sql)
            for empty_side in ['a','b']:
                sides={side:'(SELECT * FROM business.items'+(' WHERE id<0' if side==empty_side else '')+') '+side for side in ['a','b']}
                sql='SELECT a.id,b.id FROM '+sides['a']+' JOIN '+sides['b']+' ON CAST(a.label AS BIGINT)=CAST(b.label AS BIGINT)'
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()
                assert query(sql)==expected==[],sql
                boundaries.append(sql)
            sql='SELECT a.id,b.id FROM '+source+' a JOIN '+source+' b ON LOWER(a.s) IS NOT DISTINCT FROM LOWER(b.s) ORDER BY a.id,b.id'
            expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()
            saved=root/'computed-switches.bound';saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            for reuse in ['on','off']:
                options=['--native-query',saved,'--partitions','3','--join-strategy','shuffle',
                         '--reuse-hash-partitioning',reuse,'--native-optimizer-rule','join-order=off',
                         '--native-optimizer-rule','build-side-probe-side=off','--native-optimizer-rule','unused-columns=off']
                described=explain_native(options)
                assert any(line.startswith('exchange ') and 'kind 0 ' in line for line in described.splitlines()),described
                job=root/('computed-switches-'+reuse);output=execute_native(job,options)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                assert db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()==expected,(reuse,expected)
            sql="SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON LOWER(a.label)=LOWER(b.label) AND MOD(1,a.id-a.id)=0"
            rows,errors,_,_=client.query(sql);assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            (root/'computed-join-acceptance.json').write_text(json.dumps({'checks':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'fallible_predicate_error_checked':True,'boundary_queries':boundaries,'reuse_switches':['on','off'],'policy_workers':2},ensure_ascii=False,indent=2)+'\n')
            print('PASS computed Join key projection, physical exchanges, NULL/duplicates, widening/fallback and errors',flush=True)
            return
        if args.case=='concat-ws':
            source="(SELECT id,CASE id WHEN 1 THEN ' Aaé你好 ' WHEN 2 THEN ' x ' WHEN 3 THEN '' WHEN 4 THEN '😀é' ELSE label END AS s FROM business.items) t"
            concat_queries=[
                "SELECT id,CONCAT_WS('💠é',s,'',NULL,'x') AS v,CONCAT_WS('',s,NULL,'z') AS empty FROM "+source+" ORDER BY id",
                "SELECT id,CONCAT_WS(CASE WHEN active THEN '|' ELSE NULL END,label,'x',NULL) AS dynamic FROM business.items ORDER BY id",
                "SELECT id,CONCAT_WS(label) AS only_sep,CONCAT_WS('|') AS literal_sep,CONCAT_WS('|',NULL::TEXT,NULL::TEXT) AS all_null FROM business.items ORDER BY id",
                "SELECT CONCAT_WS('|',label,'') AS k,COUNT(*),COUNT(DISTINCT CONCAT_WS('',label,NULL)) AS d,SUM(LENGTH(CONCAT_WS('|',label,'x'))) AS s FROM business.items GROUP BY CONCAT_WS('|',label,'') ORDER BY k",
                "SELECT CONCAT_WS('|',label,'x') AS k,COUNT(*),GROUPING(CONCAT_WS('|',label,'x')) AS g FROM business.items GROUP BY ROLLUP(CONCAT_WS('|',label,'x')) ORDER BY g,k NULLS FIRST",
                "SELECT DISTINCT CONCAT_WS('💠',label,'') AS v FROM business.items ORDER BY v LIMIT 4",
                "SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON CONCAT_WS('|',a.label,'x')=CONCAT_WS('|',b.label,'x') WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id",
                "SELECT id,COUNT(CONCAT_WS('|',label,NULL)) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id",
                "SELECT id FROM business.items ORDER BY CONCAT_WS('|',label,'x'),id DESC LIMIT 8 OFFSET 2",
                "SELECT id,CONCAT_WS('|',LPAD(label,4,'x'),NULLIF(label,'你好'),RPAD(label,4,'x')) AS v FROM business.items ORDER BY id",
            ]
            for sql in concat_queries:
                oracle=sql.replace('CONCAT_WS(label)',"CONCAT_WS(label,NULL::VARCHAR)").replace("CONCAT_WS('|')","CONCAT_WS('|',NULL::VARCHAR)").replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            rows,errors,desc,_=client.query("SELECT CONCAT_WS('|',label,NULL) AS a,CONCAT_WS(label,'x') AS b FROM business.items LIMIT 1")
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[25,25],types
            query('PREPARE concatws_argument(text,text) AS SELECT CONCAT_WS($1,label,$2) FROM business.items WHERE id=1')
            for args_sql,expected in [("':','x'",[['你好:x']]),("NULL,'x'",[[None]]),("':',NULL",[['你好']]),("'',''",[['你好']]),("':',''",[['你好:']])]:
                assert query('EXECUTE concatws_argument('+args_sql+')')==expected,(args_sql,expected)
            query('DEALLOCATE concatws_argument')
            for separator in ["'|'","NULL::TEXT"]:
                sql='SELECT CONCAT_WS('+separator+",label,SUBSTRING(label,1,-1)) AS v FROM business.items ORDER BY id"
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                assert query(sql)==expected,(sql,expected)
            rows,errors,_,_=client.query("SELECT CONCAT_WS('|',label,LPAD(COALESCE(label,''),4,'')) AS v FROM business.items")
            assert not rows and errors and 'Insufficient padding in LPAD' in errors[0]['M'],(rows,errors)
            sql="SELECT CONCAT_WS('|',id) FROM business.items ORDER BY id"
            oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")")
            expected=[[str(v) for v in row] for row in db.execute(oracle).fetchall()]
            assert query(sql)==expected,(sql,expected)
            failed("SELECT CONCAT_WS('|',VARIADIC ARRAY[label,'x']) FROM business.items",'0A000')
            assert query("SELECT pg_catalog.concat_ws('|') AS empty,pg_catalog.concat_ws(NULL::TEXT) AS missing")==[['',None]]
            assert json.loads((frontend/'frontend.json').read_text())['builtin_compatibility_revision']==2
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query("PREPARE concatws_acl AS SELECT CONCAT_WS('|',label,'x') FROM business.items WHERE id=1");query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.concat_ws(text,"any") FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ["SELECT CONCAT_WS('|',label,'x') FROM business.items",'EXECUTE concatws_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.concat_ws(text,"any") TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE concatws_acl')==[['你好|x']];query('DEALLOCATE concatws_acl');query('RESET ROLE')
            query('SET ROLE lemo_reader');query('PREPARE separator_acl AS SELECT CONCAT_WS(label) FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.concat_ws(text) FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ['SELECT CONCAT_WS(label) FROM business.items','EXECUTE separator_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            assert query("SELECT CONCAT_WS('|',label,'x') FROM business.items WHERE id=1")==[['你好|x']]
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.concat_ws(text) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE separator_acl')==[['']];query('DEALLOCATE separator_acl');query('RESET ROLE')
            (root/'concat-ws-acceptance.json').write_text(json.dumps({'queries':concat_queries,'describe_oids':types,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'negative_substring_checked':True,'padding_error_checked':True,'function_acl_checked':True,'separator_only_overload_acl_checked':True,'builtin_compatibility_revision':2,'variadic_arrays_rejected':True,'integer_content_checked':True},ensure_ascii=False,indent=2)+'\n')
            print('PASS CONCAT_WS, Unicode/NULL/empty, combinations, parameters, errors and function ACL',flush=True)
            return
        if args.case=='extrema':
            extrema_queries=[
                "SELECT id,GREATEST(id,amount,NULL) AS g,LEAST(id,amount,NULL) AS l,GREATEST(label,'z') AS t,LEAST(active,FALSE) AS b FROM business.items ORDER BY id",
                'SELECT id,GREATEST(NULL::INTEGER,NULL::INTEGER) AS g,LEAST(id) AS l,GREATEST(NULL::INTEGER,id) AS n FROM business.items ORDER BY id',
                'SELECT id,GREATEST(id/2,id) AS g,LEAST(id,id/2) AS l FROM business.items WHERE id<7 ORDER BY id',
                'SELECT id,GREATEST(price,id) AS g,LEAST(price,id) AS l,LEAST(wide,CAST(id AS DECIMAL(38,0))) AS w FROM business.money ORDER BY id',
                "SELECT id,GREATEST(day,DATE '2000-01-01') AS g,LEAST(day,DATE '2000-01-01') AS l FROM business.date_values ORDER BY id",
                'SELECT id,GREATEST(value,CAST(1 AS SMALLINT)) AS g,LEAST(value,CAST(1 AS SMALLINT)) AS l FROM business.small_numbers ORDER BY id',
                'SELECT id,CAST(GREATEST(value,CAST(0 AS REAL)) AS DOUBLE PRECISION) AS g,CAST(LEAST(value,CAST(1 AS REAL)) AS DOUBLE PRECISION) AS l FROM business.real_numbers ORDER BY id',
                "SELECT GREATEST(active,FALSE) AS k,COUNT(*),COUNT(DISTINCT LEAST(label,'z')) AS d,SUM(GREATEST(id,2)) AS s FROM business.items GROUP BY GREATEST(active,FALSE) ORDER BY k",
                "SELECT LEAST(label,'z') AS k,COUNT(*),GROUPING(LEAST(label,'z')) AS g FROM business.items GROUP BY ROLLUP(LEAST(label,'z')) ORDER BY g,k NULLS FIRST",
                'SELECT DISTINCT GREATEST(id,2) AS v FROM business.items ORDER BY v LIMIT 8 OFFSET 1',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON LEAST(a.id,2)=b.id WHERE a.id<6 ORDER BY a.id,b.id',
                'SELECT id,SUM(GREATEST(id,2)) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id',
                "SELECT id FROM business.items ORDER BY GREATEST(label,'z'),id DESC LIMIT 8",
            ]
            for sql in extrema_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values').replace('business.small_numbers','small_numbers').replace('business.real_numbers','real_numbers')
                expected=db.execute(oracle).fetchall();actual=query(sql);assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):assert math.isnan(float(value)) if math.isnan(reference) else math.isclose(float(value),reference,rel_tol=1e-12,abs_tol=0),(sql,value,reference)
                        elif isinstance(reference,(int,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            rows,errors,desc,_=client.query("SELECT GREATEST(id,amount) AS i,LEAST(label,'z') AS t,GREATEST(active,FALSE) AS b,LEAST(day,day) AS d,GREATEST(id/2,id) AS f,LEAST(CAST(id AS SMALLINT),CAST(1 AS SMALLINT)) AS s,LEAST(CAST(id AS REAL),CAST(1 AS REAL)) AS r FROM business.items LIMIT 1")
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[20,25,16,1082,701,21,700],types
            query('PREPARE extrema_argument(integer) AS SELECT id,GREATEST(NULLIF(id,2),$1) AS g,LEAST(NULLIF(id,2),$1) AS l FROM business.items WHERE id<4 ORDER BY id')
            assert query('EXECUTE extrema_argument(NULL)')==[['0','0','0'],['1','1','1'],['2',None,None],['3','3','3']]
            assert query('EXECUTE extrema_argument(2)')==[['0','2','0'],['1','2','1'],['2','2','2'],['3','3','2']];query('DEALLOCATE extrema_argument')
            for name in ['GREATEST','LEAST']:
                rows,errors,_,_=client.query('SELECT '+name+'(NULL::INTEGER,mod(1,id-id)) AS v FROM business.items LIMIT 1')
                assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
                native_baseline('SELECT '+name+'(wide,fraction) FROM business.money ORDER BY id')
                rows,errors,_,_=client.query('SELECT '+name+'(CAST(wide AS DECIMAL(38,10)),fraction) FROM business.money LIMIT 1')
                assert not rows and errors and 'range' in errors[0]['M'].lower(),(rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query('PREPARE extrema_acl AS SELECT GREATEST(id,2) FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.int4gt(integer,integer) FROM PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE extrema_acl')==[['2']]
            rows,errors,_,_=client.query('SELECT id>2 FROM business.items');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
            query('DEALLOCATE extrema_acl');query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.int4gt(integer,integer) TO PUBLIC')
            (root/'extrema-acceptance.json').write_text(json.dumps({'queries':extrema_queries,'describe_oids':types,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'error_zero_delivery':True,'implementation_function_acl_checked':True,'float_rel_tol':1e-12},ensure_ascii=False,indent=2)+'\n')
            print('PASS GREATEST/LEAST, NULL/mixed types, combinations, parameters, errors and ACL',flush=True)
            return
        if args.case=='null-if':
            nullif_queries=[
                "SELECT id,NULLIF(id,amount) AS v,NULLIF(label,'你好') AS t,label AS original,NULLIF(active,FALSE) AS b FROM business.items ORDER BY id",
                'SELECT id,NULLIF(id,id) AS same,NULLIF(id,NULL) AS keep,NULLIF(NULL::INTEGER,id) AS missing FROM business.items ORDER BY id',
                'SELECT id,NULLIF(id/2,id) AS v FROM business.items WHERE id<7 ORDER BY id',
                'SELECT id,NULLIF(price,id) AS v,price AS original FROM business.money ORDER BY id',
                'SELECT id,NULLIF(wide,id) AS w,NULLIF(fraction,fraction) AS f FROM business.money ORDER BY id',
                'SELECT id,NULLIF(value,1::BIGINT) AS v FROM business.small_numbers ORDER BY id',
                'SELECT id,NULLIF(value,1.5::DOUBLE PRECISION) AS v FROM business.real_numbers WHERE id<7 ORDER BY id',
                'SELECT id,NULLIF(day,day) AS v,day AS original FROM business.date_values ORDER BY id',
                "SELECT NULLIF(active,FALSE) AS k,COUNT(*),COUNT(DISTINCT NULLIF(label,'你好')) AS d,SUM(NULLIF(id,2)) AS s FROM business.items GROUP BY NULLIF(active,FALSE) ORDER BY k NULLS FIRST",
                "SELECT NULLIF(label,'你好') AS k,COUNT(*),GROUPING(NULLIF(label,'你好')) AS g FROM business.items GROUP BY ROLLUP(NULLIF(label,'你好')) ORDER BY g,k NULLS FIRST",
                'SELECT DISTINCT NULLIF(id,2) AS v FROM business.items ORDER BY v NULLS FIRST LIMIT 8 OFFSET 1',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON NULLIF(a.id,2)=b.id WHERE a.id<6 ORDER BY a.id,b.id',
                "SELECT id,COUNT(NULLIF(label,'你好')) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id",
                "SELECT id FROM business.items WHERE NULLIF(active,FALSE) IS TRUE ORDER BY NULLIF(label,'你好') NULLS FIRST,id DESC LIMIT 8",
            ]
            for sql in nullif_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values').replace('business.small_numbers','small_numbers').replace('business.real_numbers','real_numbers')
                expected=db.execute(oracle).fetchall();actual=query(sql);assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            rows,errors,desc,_=client.query('SELECT NULLIF(id,amount) AS i,NULLIF(label,label) AS t,NULLIF(active,active) AS b,NULLIF(day,day) AS d,NULLIF(id/2,id) AS f,NULLIF(CAST(id AS SMALLINT),amount) AS s,NULLIF(CAST(id AS REAL),amount) AS r FROM business.items LIMIT 1')
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[23,25,16,1082,701,21,700],types
            query('PREPARE nullif_argument(integer) AS SELECT NULLIF(id,$1) AS v FROM business.items WHERE id<4 ORDER BY id')
            assert query('EXECUTE nullif_argument(2)')==[['0'],['1'],[None],['3']]
            assert query('EXECUTE nullif_argument(NULL)')==[['0'],['1'],['2'],['3']];query('DEALLOCATE nullif_argument')
            assert query('SELECT NULLIF(NULL::INTEGER,mod(1,id-id)) AS v FROM business.items LIMIT 1')==[[None]]
            native_baseline('SELECT NULLIF(CASE WHEN id>=0 THEN NULL::INTEGER ELSE id END,mod(1,id-id)) AS v FROM business.items LIMIT 1')
            for sql in ['SELECT NULLIF(mod(1,id-id),id) AS v FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(sql,rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query('PREPARE nullif_acl AS SELECT NULLIF(id,2) FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ['SELECT NULLIF(id,2) FROM business.items','EXECUTE nullif_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE nullif_acl')==[['1']];query('DEALLOCATE nullif_acl');query('RESET ROLE')
            (root/'null-if-acceptance.json').write_text(json.dumps({'queries':nullif_queries,'describe_oids':types,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'both_operands_error_checked':True,'function_acl_checked':True},ensure_ascii=False,indent=2)+'\n')
            print('PASS NULLIF, mixed types, NULL/duplicates, combinations, parameters and function ACL',flush=True)
            return
        if args.case=='text-repeat':
            source="(SELECT id,CASE id WHEN 1 THEN '你好' WHEN 2 THEN '😀é' WHEN 3 THEN '' ELSE label END AS s FROM business.items) t"
            repeat_queries=[
                "SELECT id,REPEAT(s,3) AS r,REPEAT(s,0) AS z,REPEAT(s,-2147483648) AS n FROM "+source+" ORDER BY id",
                "SELECT id,REPEAT(s,CAST(mod(id,5)-2 AS INTEGER)) AS r,REPEAT(s,NULL) AS n FROM "+source+" ORDER BY id",
                "SELECT REPEAT(label,2) AS k,COUNT(*),COUNT(DISTINCT REPEAT(label,3)) FROM business.items GROUP BY REPEAT(label,2) ORDER BY k NULLS FIRST",
                "SELECT REPEAT(label,2) AS k,COUNT(*),GROUPING(REPEAT(label,2)) FROM business.items GROUP BY ROLLUP(REPEAT(label,2)) ORDER BY 3,k NULLS FIRST",
                "SELECT DISTINCT REPEAT(label,2) AS r FROM business.items ORDER BY r NULLS FIRST LIMIT 4",
                "SELECT a.id,b.id FROM business.items a JOIN business.items b ON REPEAT(a.label,2)=REPEAT(b.label,2) WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id",
                "SELECT id,COUNT(REPEAT(label,2)) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id",
                "SELECT id FROM business.items ORDER BY REPEAT(label,2) NULLS FIRST,id DESC LIMIT 8 OFFSET 2",
                "SELECT REPEAT(label,2) AS r FROM business.items WHERE false UNION ALL SELECT REPEAT(label,0) FROM business.items ORDER BY r NULLS FIRST",
                "WITH x AS MATERIALIZED (SELECT id,REPEAT(label,2) AS r FROM business.items) SELECT a.id,a.r,b.r FROM x a JOIN x b ON a.id=b.id WHERE a.id<5 ORDER BY a.id",
            ]
            for sql in repeat_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            query('PREPARE repeat_argument(integer,text) AS SELECT REPEAT($2,$1) AS r FROM business.items WHERE id=1')
            for args_sql,expected in [("3,'你好'",[['你好你好你好']]),("-2,'x'",[['']]),("2147483647,''",[['']]),("2147483647,NULL",[[None]]),("NULL,'x'",[[None]])]:
                assert query('EXECUTE repeat_argument('+args_sql+')')==expected,(args_sql,expected)
            for args_sql,message in [("2147483647,'你好'",'maximum supported string size'),("2147483648,'x'",'out of range')]:
                rows,errors,_,_=client.query('EXECUTE repeat_argument('+args_sql+')');assert not rows and errors and message in errors[0]['M'].lower(),(rows,errors)
            query('DEALLOCATE repeat_argument')
            rows,errors,_,_=client.query('SELECT REPEAT(label,mod(1,id-id)) FROM business.items')
            assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            rows,errors,desc,_=client.query('SELECT REPEAT(label,2) AS r FROM business.items LIMIT 1');assert not errors and desc,(errors,desc)
            offset=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,offset+6)[0]==25
            for sql in ["SELECT REPEAT(label,1.5) FROM business.items","SELECT REPEAT(id,2) FROM business.items","SELECT REPEAT(label) FROM business.items"]:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query('PREPARE repeat_acl AS SELECT REPEAT(label,2) FROM business.items WHERE id=1');baseline=query('EXECUTE repeat_acl');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.repeat(text,integer) FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ['SELECT REPEAT(label,2) FROM business.items','EXECUTE repeat_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.repeat(text,integer) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE repeat_acl')==baseline;query('DEALLOCATE repeat_acl');query('RESET ROLE')
            (root/'text-repeat-acceptance.json').write_text(json.dumps({'queries':repeat_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'describe_oid':25,'oversize_rejected':True,'error_zero_delivery':True,'function_acl_checked':True},ensure_ascii=False,indent=2)+'\n')
            print('PASS repeat Unicode/NULL/negative counts, combinations, parameters and function ACL',flush=True)
            return
        if args.case=='text-padding':
            source="(SELECT id,CASE id WHEN 1 THEN ' Aaé你好 ' WHEN 2 THEN ' x ' WHEN 3 THEN '' WHEN 4 THEN '😀é' ELSE label END AS s FROM business.items) t"
            padding_queries=[
                "SELECT id,LPAD(s,8,'é😀') AS l,RPAD(s,8,'é😀') AS r,LPAD(s,1,'x') AS t,RPAD(s,0,'x') AS z FROM "+source+" ORDER BY id",
                "SELECT id,LPAD(s,0,'') AS l,RPAD(s,0,'') AS r,LPAD(s,-2,'') AS n,RPAD(s,-2,'x') AS p,LPAD(s,8) AS d FROM "+source+" ORDER BY id",
                "SELECT id,LPAD(s,-2147483648,'x') AS n,RPAD(s,0,'') AS empty,LPAD(s,NULL,'x') AS nl,RPAD(s,-1,NULL) AS np FROM "+source+" ORDER BY id",
                "SELECT LPAD(label,4,'x') AS k,COUNT(*),COUNT(DISTINCT RPAD(label,3,'x')) AS d FROM business.items GROUP BY LPAD(label,4,'x') ORDER BY k NULLS FIRST",
                "SELECT RPAD(label,4,'é') AS k,COUNT(*),GROUPING(RPAD(label,4,'é')) AS g FROM business.items GROUP BY ROLLUP(RPAD(label,4,'é')) ORDER BY g,k NULLS FIRST",
                "SELECT DISTINCT LPAD(label,6,'x') AS v FROM business.items ORDER BY v NULLS FIRST LIMIT 4",
                "SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON LPAD(a.label,4,'x')=RPAD(b.label,4,'x') WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id",
                "SELECT id,COUNT(LPAD(label,4,'x')) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id",
                "SELECT id FROM business.items ORDER BY LPAD(label,6,'x') NULLS FIRST,id DESC LIMIT 8 OFFSET 2",
            ]
            for sql in padding_queries:
                oracle=sql.replace('LPAD(s,8)',"LPAD(s,8,' ')").replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            query('PREPARE padding_argument(integer,text) AS SELECT LPAD(label,$1,$2) AS l,RPAD(label,$1,$2) AS r FROM business.items WHERE id=1')
            for args_sql,expected in [("5,'éx'",[['éxé你好','你好éxé']]),("-2,'x'",[['','']]),("1,''",[['你','你']]),("NULL,'x'",[[None,None]]),("-1,NULL",[[None,None]])]:
                assert query('EXECUTE padding_argument('+args_sql+')')==expected,(args_sql,expected)
            rows,errors,_,_=client.query("EXECUTE padding_argument(5,'')")
            assert not rows and errors and 'Insufficient padding' in errors[0]['M'],(rows,errors)
            rows,errors,_,_=client.query("EXECUTE padding_argument(2147483648,'x')")
            assert not rows and errors and errors[0]['C']=='22003',(rows,errors);query('DEALLOCATE padding_argument')
            for name in ['LPAD','RPAD']:
                rows,errors,_,_=client.query('SELECT '+name+"(label,mod(1,id-id),'x') AS v FROM business.items")
                assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            rows,errors,desc,_=client.query("SELECT LPAD(label,4) AS l,RPAD(label,4,'x') AS r FROM business.items LIMIT 1")
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[25,25],types
            for name in ['lpad','rpad']:
                rows,errors,_,_=client.query('SELECT '+name+"(label,4,'') FROM business.items")
                assert not rows and errors and 'Insufficient padding in '+name.upper() in errors[0]['M'],(rows,errors)
                rows,errors,_,_=client.query('SELECT '+name+"(COALESCE(label,''),1100000000,'😀') FROM business.items LIMIT 1")
                assert not rows and errors and 'maximum supported string size' in errors[0]['M'],(rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            for name in ['lpad','rpad']:
                for signature,sql in [('text,integer',name+'(label,4)'),('text,integer,text',name+"(label,4,'x')")]:
                    query('SET ROLE lemo_reader');query('PREPARE padding_acl AS SELECT '+sql+' FROM business.items WHERE id=1');baseline=query('EXECUTE padding_acl');query('RESET ROLE')
                    query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+name+'('+signature+') FROM PUBLIC');query('SET ROLE lemo_reader')
                    for denied in ['SELECT '+sql+' FROM business.items','EXECUTE padding_acl']:
                        rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
                    query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+name+'('+signature+') TO PUBLIC');query('SET ROLE lemo_reader')
                    assert query('EXECUTE padding_acl')==baseline;query('DEALLOCATE padding_acl');query('RESET ROLE')
            (root/'text-padding-acceptance.json').write_text(json.dumps({'queries':padding_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'describe_oids':types,'oversize_rejected':True,'empty_fill_extension_rejected':True,'error_zero_delivery':True,'four_function_acl_signatures_checked':True},ensure_ascii=False,indent=2)+'\n')
            print('PASS text padding, Unicode/NULL/empty fill, combinations, parameters and function ACL',flush=True)
            return
        if args.case=='boolean-tests':
            forms=['IS TRUE','IS NOT TRUE','IS FALSE','IS NOT FALSE','IS UNKNOWN','IS NOT UNKNOWN']
            truth_sql='SELECT id,'+','.join('active '+form+' AS b'+str(i) for i,form in enumerate(forms))+' FROM business.items ORDER BY id'
            truth_queries=[truth_sql,
                'SELECT active IS TRUE AS k,COUNT(*) AS n,COUNT(DISTINCT active IS UNKNOWN) AS d FROM business.items GROUP BY active IS TRUE ORDER BY k',
                'SELECT active IS NOT FALSE AS k,COUNT(*),GROUPING(active IS NOT FALSE) AS g FROM business.items GROUP BY ROLLUP(active IS NOT FALSE) ORDER BY g,k',
                'SELECT DISTINCT active IS NOT TRUE AS n FROM business.items ORDER BY n DESC LIMIT 1',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active IS TRUE AND b.active IS FALSE WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id',
                'SELECT id,COUNT(active IS TRUE) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id',
                'SELECT id FROM business.items ORDER BY active IS NOT TRUE,id DESC LIMIT 8 OFFSET 2',
                'SELECT BOOL_AND(active) IS UNKNOWN AS n,BOOL_OR(active) IS TRUE AS t FROM business.items WHERE id=0',
                'SELECT id,(active IS TRUE) IS FALSE AS nested,CASE WHEN active IS UNKNOWN THEN 1 ELSE 0 END AS n FROM business.items ORDER BY id',
            ]+['SELECT id FROM business.items WHERE active '+form+' ORDER BY id' for form in forms]
            for sql in truth_queries:
                expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            query('PREPARE truth_argument(boolean) AS SELECT '+','.join('$1 '+form+' AS b'+str(i) for i,form in enumerate(forms))+' FROM business.items WHERE id=1')
            for value,expected in [('NULL',['f','t','f','t','t','f']),('TRUE',['t','f','f','t','f','t']),('FALSE',['f','t','t','f','f','t'])]:
                assert query('EXECUTE truth_argument('+value+')')==[expected],value
            query('DEALLOCATE truth_argument')
            rows,errors,desc,_=client.query(truth_sql+' LIMIT 1')
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[23]+[16]*6,types
            rows,errors,_,_=client.query('SELECT id IS TRUE FROM business.items')
            assert not rows and errors and errors[0]['C']=='42804',(rows,errors)
            for form in forms:
                rows,errors,_,_=client.query('SELECT (mod(1,id-id)=0) '+form+' AS result FROM business.items')
                assert errors and not rows and 'division by zero' in errors[0]['M'].lower(),(form,rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query('PREPARE truth_acl AS SELECT active IS TRUE AS t FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.booleq(boolean,boolean) FROM PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE truth_acl')==[['f']]
            assert query('SELECT active IS FALSE AS f FROM business.items WHERE id=1')==[['t']]
            rows,errors,_,_=client.query('SELECT active=TRUE FROM business.items')
            assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
            query('DEALLOCATE truth_acl');query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.booleq(boolean,boolean) TO PUBLIC')
            (root/'boolean-tests-acceptance.json').write_text(json.dumps({'queries':truth_queries,'forms':forms,'describe_oids':types,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameter_truth_table_checked':True,'error_zero_delivery':True,'implementation_function_acl_checked':True},indent=2)+'\n')
            print('PASS BOOLEAN tests, complete truth table, NULL/duplicates, combinations, parameters and ACL',flush=True)
            return
        if args.case=='null-safe-equality':
            equality_queries=[
                "SELECT id,label IS DISTINCT FROM label AS d,label IS NOT DISTINCT FROM NULL AS n,label IS DISTINCT FROM 'x' AS x FROM business.items ORDER BY id",
                'SELECT id FROM business.items WHERE active IS NOT DISTINCT FROM NULL ORDER BY id',
                'SELECT active IS DISTINCT FROM NULL AS k,COUNT(*) AS n,COUNT(DISTINCT label IS DISTINCT FROM NULL) AS d FROM business.items GROUP BY active IS DISTINCT FROM NULL ORDER BY k',
                'SELECT active IS NOT DISTINCT FROM NULL AS k,COUNT(*) AS n,GROUPING(active IS NOT DISTINCT FROM NULL) AS g FROM business.items GROUP BY ROLLUP(active IS NOT DISTINCT FROM NULL) ORDER BY g,k',
                'SELECT DISTINCT label IS NOT DISTINCT FROM NULL AS n FROM business.items ORDER BY n DESC LIMIT 1',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active IS NOT DISTINCT FROM b.active WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id',
                'SELECT a.id AS a,b.id AS b FROM business.items a LEFT JOIN business.items b ON a.label IS NOT DISTINCT FROM b.label AND b.id<3 WHERE a.id<6 ORDER BY a.id,b.id NULLS FIRST',
                'SELECT id,COUNT(label IS DISTINCT FROM NULL) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id',
                'SELECT id FROM business.items ORDER BY label IS DISTINCT FROM NULL,id DESC LIMIT 8 OFFSET 2',
                'SELECT id,day IS NOT DISTINCT FROM day AS d FROM business.date_values ORDER BY id',
                'SELECT id,price IS DISTINCT FROM NULL AS d,price IS NOT DISTINCT FROM price AS same FROM business.money ORDER BY id',
                'SELECT id,id/2 IS DISTINCT FROM id AS d FROM business.items WHERE id<7 ORDER BY id',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON b.active IS NOT DISTINCT FROM a.active AND a.label=b.label WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b '
                'ON a.label=b.label AND b.active IS NOT DISTINCT FROM a.active AND a.id<b.id '
                'WHERE a.id<16 AND b.id<16 ORDER BY a.id,b.id',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active IS DISTINCT FROM b.active WHERE a.id<4 AND b.id<4 ORDER BY a.id,b.id',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active IS NOT DISTINCT FROM b.active OR a.id=b.id WHERE a.id<4 AND b.id<4 ORDER BY a.id,b.id',
            ]
            typed_keys=[('items','id',typed),('items','label',typed),('small_numbers','value',small_file),('real_numbers','value',real_file),('floating','value',floating_file),('date_values','day',dates_file),('money','price',money),('money','fraction',money)]
            def typed_join(table,field,ordered=True):
                identity='value' if table=='floating' else 'id'
                sql='SELECT a.'+identity+' AS a,b.'+identity+' AS b FROM business.'+table+' a JOIN business.'+table+' b ON a.'+field+' IS NOT DISTINCT FROM b.'+field
                return sql+' ORDER BY a.'+identity+' NULLS FIRST,b.'+identity+' NULLS FIRST' if ordered else sql
            equality_queries.extend(typed_join(table,field) for table,field,_ in typed_keys)
            for sql in equality_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values').replace('business.small_numbers','small_numbers').replace('business.real_numbers','real_numbers').replace('business.floating','floating')
                expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            physical_checks=[]
            for comparison in ['IS NOT DISTINCT FROM','IS DISTINCT FROM']:
                sql='SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active '+comparison+' b.active WHERE a.id<6 AND b.id<6'
                bound=root/('null-safe-'+str(len(physical_checks))+'.bound');bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                for strategy in ['auto','shuffle','broadcast-right'] if comparison=='IS NOT DISTINCT FROM' else ['auto','broadcast-right']:
                    described=explain_native(['--native-query',bound,'--shared-table','items='+str(typed),'--partitions','3','--join-strategy',strategy])
                    exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                    hashes=sum(row[row.index('kind')+1]=='0' for row in exchanges);broadcasts=sum(row[row.index('kind')+1]=='1' for row in exchanges)
                    gathers=sum(row[row.index('kind')+1]=='2' for row in exchanges)
                    expected_hash=comparison=='IS NOT DISTINCT FROM' and strategy!='broadcast-right'
                    expected_cartesian=comparison=='IS DISTINCT FROM' and strategy=='auto'
                    assert (hashes,broadcasts,gathers)==(
                        2 if expected_hash else 0,1 if strategy=='broadcast-right' else 0,
                        2 if expected_cartesian else 0),(comparison,strategy,described)
                    path=root/('null-safe-physical-'+str(len(physical_checks))+'.txt');path.write_text(described)
                    physical_checks.append({'comparison':comparison,'strategy':strategy,'hash_exchanges':hashes,
                                            'broadcast_exchanges':broadcasts,'gather_exchanges':gathers,'plan':str(path)})
            for table,field,file in typed_keys:
                sql=typed_join(table,field,ordered=False)
                bound=root/('null-safe-'+str(len(physical_checks))+'.bound');bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                described=explain_native(['--native-query',bound,'--shared-table',table+'='+str(file),'--partitions','3','--join-strategy','auto'])
                exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                hashes=sum(row[row.index('kind')+1]=='0' for row in exchanges);broadcasts=sum(row[row.index('kind')+1]=='1' for row in exchanges)
                assert hashes==2 and broadcasts==0,(table,field,described)
                path=root/('null-safe-physical-'+str(len(physical_checks))+'.txt');path.write_text(described)
                physical_checks.append({'source':table,'field':field,'strategy':'auto','hash_exchanges':hashes,'broadcast_exchanges':broadcasts,'plan':str(path)})
            query('PREPARE null_safe(integer) AS SELECT id,id IS NOT DISTINCT FROM $1 AS same FROM business.items WHERE id<4 ORDER BY id')
            for value in ['NULL','2']:
                actual=query('EXECUTE null_safe('+value+')')
                assert actual==[[str(i),'t' if str(i)==value else 'f'] for i in range(4)],(value,actual)
            query('DEALLOCATE null_safe')
            for index,(failure,expected_error) in enumerate([
                ('id+2147483647','overflow in addition'),
                ('mod(1,id-id)','division by zero'),
            ]):
                operand_sql='SELECT '+failure+' FROM business.items'
                filter_sql='SELECT id FROM business.items WHERE NULL::INTEGER IS DISTINCT FROM '+failure
                probes={
                    'operand':operand_sql,
                    'distinct_filter':filter_sql,
                    'reversed_distinct_filter':'SELECT id FROM business.items WHERE '+failure+' IS DISTINCT FROM NULL::INTEGER',
                    'explicit_not_null_filter':'SELECT id FROM business.items WHERE ('+failure+') IS NOT NULL',
                    'distinct_projection':'SELECT NULL::INTEGER IS DISTINCT FROM '+failure+' FROM business.items',
                }
                plans={
                    name:json.loads(query('EXPLAIN (FORMAT JSON) '+statement)[0][0])[0]
                    for name,statement in probes.items()
                }
                outcomes,duckdb_outcomes={},{}
                for name,statement in probes.items():
                    rows,errors,_,_=client.query(statement)
                    outcomes[name]={'row_count':len(rows),'errors':errors}
                    probe_sql=statement.replace('business.items','read_parquet('+literal(typed)+')')
                    try:
                        duckdb_outcomes[name]={'row_count':len(db.execute(probe_sql).fetchall())}
                    except duckdb.Error as error:
                        duckdb_outcomes[name]={'error':str(error)}
                diagnostic={'pg_plans':plans,'duckdb_outcomes':duckdb_outcomes,'pg_outcomes':outcomes}
                (root/f'null-safe-error-{index}-plans.json').write_text(json.dumps(diagnostic,indent=2)+'\n')
                # The explicit null check is diagnostic: DuckDB may simplify it
                # even when its distinct comparison evaluates the operand.
                required=['operand','distinct_filter','reversed_distinct_filter','distinct_projection']
                for name in required:
                    outcome=outcomes[name]
                    assert not outcome['row_count'] and any(
                        expected_error in error.get('M','').lower() for error in outcome['errors']
                    ),(failure,name,outcome)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query('PREPARE distinct_acl AS SELECT id IS DISTINCT FROM 2 AS d FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ['SELECT id IS DISTINCT FROM 2 FROM business.items','EXECUTE distinct_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE distinct_acl')==[['t']];query('DEALLOCATE distinct_acl');query('RESET ROLE')
            (root/'null-safe-equality-acceptance.json').write_text(json.dumps({'queries':equality_queries,'physical_checks':physical_checks,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'null_parameter_checked':True,'error_zero_delivery':True,'function_acl_checked':True},indent=2)+'\n')
            print('PASS NULL-safe equality, NULL/duplicates, combinations, parameters and function ACL',flush=True)
            return
        if args.case=='date-extract':
            parts=['year','month','day','quarter','doy','dow','isodow','week','isoyear']
            dates_queries=['SELECT id,'+','.join('EXTRACT('+part+' FROM day) AS '+part for part in parts)+' FROM business.date_values ORDER BY id',
                'SELECT EXTRACT(year FROM day) AS y,COUNT(*) AS n,SUM(EXTRACT(month FROM day)) AS s,COUNT(DISTINCT EXTRACT(week FROM day)) AS d FROM business.date_values GROUP BY EXTRACT(year FROM day) ORDER BY y NULLS LAST',
                'SELECT EXTRACT(year FROM day) AS y,SUM(EXTRACT(month FROM day)) AS s,COUNT(*) AS n FROM business.date_values GROUP BY EXTRACT(year FROM day) ORDER BY y NULLS LAST',
                'SELECT EXTRACT(year FROM day) AS y,COUNT(*),GROUPING(EXTRACT(year FROM day)) AS g FROM business.date_values GROUP BY ROLLUP(EXTRACT(year FROM day)) ORDER BY g,y NULLS LAST',
                'SELECT DISTINCT EXTRACT(dow FROM day) AS d FROM business.date_values ORDER BY d NULLS FIRST LIMIT 5 OFFSET 1',
                'SELECT a.id AS a,b.id AS b FROM business.date_values a JOIN business.date_values b ON EXTRACT(week FROM a.day)=EXTRACT(week FROM b.day) AND EXTRACT(isoyear FROM a.day)=EXTRACT(isoyear FROM b.day) ORDER BY a.id,b.id',
                'SELECT id,EXTRACT(year FROM day+1) AS y,EXTRACT(doy FROM day-1) AS d FROM business.date_values WHERE id>0 AND id<12 ORDER BY id',
                'SELECT id,SUM(EXTRACT(month FROM day)) OVER w AS s,MIN(EXTRACT(week FROM day)) OVER w AS m,ROW_NUMBER() OVER w AS r FROM business.date_values WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                "SELECT id,EXTRACT(YEAR FROM DATE '2000-02-29') AS literal,EXTRACT(WEEK FROM day) AS w FROM business.date_values ORDER BY id",
                'SELECT id,EXTRACT(year FROM day) AS y FROM business.date_values WHERE id<0 ORDER BY id',
                'SELECT EXTRACT(year FROM day) AS v FROM business.date_values UNION ALL SELECT id FROM business.items ORDER BY v NULLS FIRST LIMIT 10',
            ]
            for sql in dates_queries:
                oracle=sql.replace('business.date_values','date_values').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()];actual=query(sql)
                assert actual==expected,(sql,actual,expected)
            assert query('SELECT pg_catalog.extract(NULL::TEXT,day) AS v FROM business.date_values ORDER BY id')==[[None]]*15
            rows,errors,desc,_=client.query('SELECT '+','.join('EXTRACT('+part+' FROM day) AS '+part for part in parts)+' FROM business.date_values LIMIT 1')
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[23]*len(parts),types
            failed('SELECT EXTRACT(epoch FROM day) FROM business.date_values','0A000')
            failed("SELECT pg_catalog.extract(CASE WHEN id=1 THEN 'year' ELSE 'month' END,day) FROM business.date_values",'0A000')
            failed("PREPARE dynamic_part(text) AS SELECT pg_catalog.extract($1,day) FROM business.date_values",'0A000')
            assert query("SELECT date_part('year',day) FROM business.date_values ORDER BY id")==query('SELECT EXTRACT(year FROM day)::DOUBLE PRECISION FROM business.date_values ORDER BY id')
            for part in parts:
                for qualifier in ("", "pg_catalog."):
                    sql = f"SELECT {qualifier}date_part('{part}',day) AS value FROM business.date_values ORDER BY id"
                    tags = []
                    actual, errors, description, _ = client.query(sql, command_tags=tags)
                    expected = db.execute(f"SELECT date_part('{part}',day) FROM date_values ORDER BY id").fetchall()
                    assert not errors and len(actual) == len(expected), (part, actual, errors)
                    assert [[None if value is None else float(value) for value in row] for row in actual] == [
                        [None if value is None else float(value) for value in row] for row in expected
                    ], (part, actual, expected)
                    assert tags == [f"SELECT {len(expected)}"], (part, tags)
                    assert struct.unpack_from("!H", description)[0] == 1, (part, description)
                    end = description.index(b"\0", 2)
                    assert description[2:end] == b"value", (part, description)
                    assert struct.unpack_from("!I", description, end + 7)[0] == 701, (part, description)
            assert query("SELECT date_part(NULL::TEXT,day) FROM business.date_values")==[[None]]*15
            failed("SELECT date_part('epoch',day) FROM business.date_values",'0A000')
            failed("PREPARE dynamic_alias(text) AS SELECT date_part($1,day) FROM business.date_values",'0A000')
            query('PREPARE date_argument(date) AS SELECT EXTRACT(year FROM $1) AS y FROM business.items WHERE id=1')
            assert query("EXECUTE date_argument(DATE '2000-02-29')")==[['2000']]
            assert query('EXECUTE date_argument(NULL)')==[[None]];query('DEALLOCATE date_argument')
            rows,errors,_,_=client.query('SELECT id,EXTRACT(year FROM day) AS y FROM business.date_infinite ORDER BY id')
            assert errors and not rows and 'finite DATE' in errors[0]['M'],(rows,errors)
            rows,errors,_,_=client.query('SELECT id,EXTRACT(year FROM day) AS y FROM business.date_infinite ORDER BY id LIMIT 1')
            assert errors and not rows and 'finite DATE' in errors[0]['M'],(rows,errors)
            assert query('SELECT id,EXTRACT(year FROM day) AS y FROM business.date_infinite WHERE id IN (0,3) ORDER BY id')==[['0','2024'],['3',None]]
            assert query('SELECT pg_catalog.extract(NULL::TEXT,day) AS y FROM business.date_infinite ORDER BY id')==[[None]]*6
            assert query('SELECT id,EXTRACT(year FROM day) AS y,EXTRACT(isoyear FROM day) AS w FROM business.date_infinite WHERE id>=4 ORDER BY id')==[['4','-1','-2'],['5','-2','-2']]
            rows,errors,desc,_=client.query("SELECT date_part('year',day) AS y FROM business.date_values LIMIT 1")
            assert not errors and desc and struct.unpack_from('!I',desc,desc.index(b'\0',2)+7)[0]==701,(errors,desc)
            assert query("SELECT id,date_part('year',day) AS y,date_part('isoyear',day) AS w FROM business.date_infinite WHERE id>=4 ORDER BY id")==[['4','-1','-2'],['5','-2','-2']]
            rows,errors,_,_=client.query("SELECT date_part('year',day) FROM business.date_infinite LIMIT 1")
            assert errors and not rows and 'finite DATE' in errors[0]['M'],(rows,errors)
            query("PREPARE alias_argument(date) AS SELECT date_part('year',$1) FROM business.items WHERE id=1")
            assert query("EXECUTE alias_argument(DATE '2000-02-29')")==[['2000']]
            assert query('EXECUTE alias_argument(NULL)')==[[None]];query('DEALLOCATE alias_argument')
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.date_values TO lemo_reader')
            query('SET ROLE lemo_reader')
            query('PREPARE date_acl AS SELECT EXTRACT(year FROM day) AS y FROM business.date_values WHERE id=4')
            query("PREPARE alias_acl AS SELECT date_part('year',day) FROM business.date_values WHERE id=4")
            assert query('EXECUTE date_acl')==[['2000']];query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.extract(text,date) FROM PUBLIC')
            query('SET ROLE lemo_reader')
            assert query('EXECUTE alias_acl')==[['2000']]
            for denied in ['SELECT EXTRACT(year FROM day) FROM business.date_values','EXECUTE date_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE')
            query('GRANT EXECUTE ON FUNCTION pg_catalog.extract(text,date) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE date_acl')==[['2000']];query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.date_part(text,date) FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ["SELECT date_part('year',day) FROM business.date_values",'EXECUTE alias_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            assert query('EXECUTE date_acl')==[['2000']];query('RESET ROLE')
            query('GRANT EXECUTE ON FUNCTION pg_catalog.date_part(text,date) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE alias_acl')==[['2000']];query('DEALLOCATE alias_acl');query('DEALLOCATE date_acl');query('RESET ROLE')
            (root/'date-extract-acceptance.json').write_text(json.dumps({'queries':dates_queries,'fields':parts,'describe_oids':types,'date_part_oid':701,'date_part_acl_checked':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'infinite_zero_delivery':True,'dynamic_field_rejected':True},indent=2)+'\n')
            print('PASS DATE extraction, leap/ISO week boundaries, NULL/duplicates, combinations and finite/error/type guards',flush=True)
            return
        if args.case=='top-k':
            top_queries=[
                'SELECT id,label,active FROM business.items ORDER BY id DESC LIMIT 4 OFFSET 3',
                'SELECT id,label,active FROM business.items ORDER BY label DESC NULLS FIRST,id LIMIT 9 OFFSET 2',
                'SELECT active,COUNT(*) AS n FROM business.items GROUP BY active ORDER BY n DESC,active NULLS LAST LIMIT 2 OFFSET 1',
                'SELECT DISTINCT label FROM business.items ORDER BY label NULLS FIRST LIMIT 1 OFFSET 1',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.id=b.id ORDER BY a.id DESC,b.id LIMIT 5 OFFSET 2',
                'SELECT id FROM business.items UNION ALL SELECT id FROM business.items ORDER BY id LIMIT 6 OFFSET 3',
                'SELECT id FROM (SELECT id FROM business.items ORDER BY id DESC LIMIT 8 OFFSET 2) s WHERE id<19 ORDER BY id LIMIT 3',
                'SELECT id FROM business.items ORDER BY id LIMIT 0',
                'SELECT id FROM business.items ORDER BY id OFFSET 20',
                'SELECT id FROM business.items WHERE id<0 ORDER BY id LIMIT 5 OFFSET 2',
                'SELECT id FROM business.items ORDER BY id LIMIT 5 OFFSET 200',
                'SELECT id,price FROM business.money ORDER BY price DESC NULLS FIRST,id LIMIT 2 OFFSET 1',
            ]
            for sql in top_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money')
                expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            for sql in ['SELECT id,ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END) AS v FROM business.items ORDER BY id LIMIT 1',
                        'SELECT id FROM business.items ORDER BY ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END) LIMIT 1']:
                rows,errors,_,_=client.query(sql);assert errors and not rows,(sql,rows,errors)
            query('PREPARE top_params(bigint,bigint) AS SELECT id FROM business.items ORDER BY id DESC LIMIT $1 OFFSET $2')
            for limit,offset in [(4,3),(0,2),(5,100)]:
                assert query('EXECUTE top_params('+str(limit)+','+str(offset)+')')==[[str(v[0])] for v in db.execute('SELECT id FROM read_parquet('+literal(typed)+') ORDER BY id DESC LIMIT '+str(limit)+' OFFSET '+str(offset)).fetchall()]
            query('DEALLOCATE top_params')
            (root/'top-k-acceptance.json').write_text(json.dumps({'queries':top_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'prepared_bindings':3,'error_zero_delivery':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS TopK SQL ordering/offset, NULL/duplicates/empty, aggregate/Join/Union and prepared/error combinations',flush=True)
            return
        if args.case=='statistical-aggregates':
            statistics_queries=[
                'SELECT VAR_SAMP(id),VAR_POP(id),STDDEV_POP(id),STDDEV_SAMP(id),VARIANCE(id),STDDEV(id) FROM business.items',
                'SELECT VAR_SAMP(id),VAR_POP(id),STDDEV_POP(id),STDDEV_SAMP(id) FROM business.items WHERE id<0',
                'SELECT VAR_SAMP(id),VAR_POP(id),STDDEV_POP(id),STDDEV_SAMP(id) FROM business.items WHERE id=1',
                'SELECT VAR_SAMP(CASE WHEN active IS NULL THEN NULL ELSE id END),VAR_POP(CASE WHEN active IS NULL THEN NULL ELSE id END) FROM business.items WHERE active IS NULL',
                'SELECT active,VAR_SAMP(amount),VAR_POP(amount),STDDEV_POP(amount),STDDEV_SAMP(amount) FROM business.items GROUP BY active ORDER BY active NULLS LAST',
                'SELECT VAR_SAMP(DISTINCT amount),VAR_POP(DISTINCT amount),STDDEV_POP(DISTINCT amount),STDDEV_SAMP(DISTINCT amount) FROM business.items',
                'SELECT VAR_SAMP(price),VAR_POP(price),STDDEV_POP(price),VARIANCE(wide),STDDEV(fraction) FROM business.money',
                'SELECT VAR_SAMP(value),VAR_POP(value),STDDEV_POP(value) FROM business.real_numbers WHERE id<6',
                'SELECT VAR_SAMP(value),VAR_POP(value),STDDEV_POP(value) FROM business.small_numbers',
                'SELECT VAR_SAMP(id) FILTER(WHERE active),VAR_POP(DISTINCT amount) FILTER(WHERE id<10),STDDEV_POP(id) FILTER(WHERE id<0),STDDEV_SAMP(id) FILTER(WHERE id=1) FROM business.items',
                'SELECT active,VAR_SAMP(id),VAR_POP(id),STDDEV_POP(id),GROUPING(active) FROM business.items GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS LAST',
                'SELECT a.active,VAR_SAMP(b.id),VAR_POP(b.id),STDDEV_POP(b.id) FROM business.items a JOIN business.items b ON a.label=b.label GROUP BY a.active HAVING VAR_POP(b.id)>0 ORDER BY a.active NULLS LAST',
                'SELECT id,VAR_SAMP(id) OVER(),VAR_POP(id) OVER(PARTITION BY active),STDDEV_POP(id) OVER() FROM business.items ORDER BY id',
                'SELECT id,VAR_SAMP(id) OVER w,VAR_POP(id) OVER w,STDDEV_POP(id) OVER w,STDDEV_SAMP(id) OVER w,ROW_NUMBER() OVER w FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,VARIANCE(id) OVER(ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING),STDDEV(id) OVER(ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id',
                'SELECT id,VAR_SAMP(id) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING),VAR_POP(id) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM business.items ORDER BY id',
            ]
            for sql in statistics_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.real_numbers','real_numbers').replace('business.small_numbers','small_numbers')
                expected=db.execute(oracle).fetchall();actual=query(sql)
                assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):assert math.isclose(float(value),reference,rel_tol=1e-9,abs_tol=1e-12),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            _,errors,desc,_=client.query('SELECT VAR_SAMP(id),VAR_POP(id),STDDEV_POP(id),VARIANCE(id),STDDEV(id) FROM business.items')
            assert not errors and desc,(errors,desc)
            offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[701]*5,types
            failed('SELECT VAR_POP(label) FROM business.items','42883')
            failed('SELECT VAR_SAMP(DISTINCT id) OVER() FROM business.items','0A000')
            failed('SELECT VAR_POP(id) FILTER(WHERE active) OVER() FROM business.items','0A000')
            for function in ('VAR_SAMP','VAR_POP','STDDEV_POP','STDDEV_SAMP'):
                for value in ('NaN','Infinity'):
                    single="SELECT "+function+"(CAST('"+value+"' AS DOUBLE PRECISION)) FROM business.items WHERE id=1"
                    assert query(single)==([[None]] if function in ('VAR_SAMP','STDDEV_SAMP') else [['0']]),(single,query(single))
                    sql="SELECT "+function+"(CASE WHEN id=1 THEN CAST('"+value+"' AS DOUBLE PRECISION) ELSE id END) FROM business.items"
                    rows,errors,_,_=client.query(sql);assert errors and not rows and 'out of range' in errors[0]['M'],(sql,rows,errors)
                fallible='ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END)'
                assert len(query('SELECT '+function+'('+fallible+') FILTER(WHERE id<22) FROM business.items'))==1
                rows,errors,_,_=client.query('SELECT '+function+'('+fallible+') FROM business.items');assert errors and not rows,(rows,errors)
            (root/'statistical-aggregates-acceptance.json').write_text(json.dumps({'queries':statistics_queries,'describe_oids':types,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'floating_comparison':{'rel_tol':1e-9,'abs_tol':1e-12},'nonfinite_policy':'native DuckDB error for multirow nonfinite input; not full Spark parity'},indent=2)+'\n')
            print('PASS statistical complete-group and window aggregates, aliases/DISTINCT/FILTER, NULL/single/empty and native error boundaries',flush=True)
            return
        if args.case=='cte-inline':
            queries=[
                'WITH s AS (SELECT id,amount FROM business.items WHERE id<5) SELECT a.id,b.amount FROM s a JOIN s b ON a.id=b.id ORDER BY a.id',
                'WITH s(x,y) AS (SELECT id,amount FROM business.items WHERE id<4 UNION ALL SELECT id,amount FROM business.items WHERE id<4) SELECT a.x,b.y FROM s a JOIN s b ON a.x=b.x ORDER BY a.x,b.y',
                'WITH s AS (SELECT id FROM business.items WHERE id<3),t AS (SELECT id FROM s UNION ALL SELECT id FROM s) SELECT id,COUNT(*) FROM (SELECT id FROM t UNION ALL SELECT id FROM t) u GROUP BY id ORDER BY id',
                'WITH s AS (SELECT id FROM business.items WHERE id<3) SELECT a.id,b.id FROM s a JOIN (WITH s AS (SELECT id FROM business.items WHERE id>20) SELECT x.id FROM s x JOIN s y ON x.id=y.id) b ON a.id%2=b.id%2 ORDER BY a.id,b.id',
                'WITH s AS (SELECT id,active FROM business.items WHERE id<6) SELECT a.id,b.id FROM s a JOIN s b ON a.active IS NOT DISTINCT FROM b.active ORDER BY a.id,b.id',
                'WITH s AS (SELECT COUNT(*) AS n,SUM(amount) AS total FROM business.items WHERE id<0) SELECT a.n,b.n,a.total,b.total FROM s a CROSS JOIN s b',
                'WITH s AS (SELECT active,SUM(amount) AS total,GROUPING(active) AS g FROM business.items GROUP BY ROLLUP(active)) SELECT a.g,b.g,a.total,b.total FROM s a JOIN s b ON a.g=b.g AND a.active IS NOT DISTINCT FROM b.active ORDER BY a.g,a.active NULLS FIRST',
                'WITH s AS (SELECT id,ROW_NUMBER() OVER(ORDER BY id) AS n,SUM(amount) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total FROM business.items) SELECT a.id,a.n,b.total FROM s a JOIN s b ON a.id=b.id WHERE a.id<4 ORDER BY a.id',
                'WITH s AS (SELECT id,amount FROM business.items ORDER BY id DESC LIMIT 5 OFFSET 1) SELECT a.id,b.id FROM s a CROSS JOIN s b WHERE a.id<20 AND b.id>19 ORDER BY a.id,b.id',
                'WITH s AS (SELECT id,CASE WHEN id<0 THEN MOD(1,id-id) ELSE id END AS safe FROM business.items) SELECT a.safe,b.safe FROM s a JOIN s b ON a.id=b.id WHERE a.id<3 ORDER BY a.id',
                'WITH s AS (SELECT id,amount FROM business.items WHERE id<0) SELECT a.id,b.amount FROM s a JOIN s b ON a.id=b.id',
                'WITH s AS (SELECT id,amount FROM business.items WHERE id<5) SELECT id,amount FROM s WHERE amount>(SELECT AVG(amount) FROM s) ORDER BY id',
            ]
            queries.extend([
                "WITH s AS (SELECT id,'s'::TEXT AS tag FROM business.items WHERE id<4 UNION ALL SELECT id,'w'::TEXT FROM business.items WHERE id<4) SELECT a.id,b.id FROM s a JOIN s b ON a.id=b.id WHERE a.tag='s' AND b.tag='w' ORDER BY a.id,b.id",
                "WITH s AS (SELECT id,'s'::TEXT AS tag FROM business.items WHERE id<4 UNION ALL SELECT id,'w'::TEXT FROM business.items WHERE id<4) SELECT a.id,b.id FROM s a JOIN s b ON a.id=b.id WHERE a.tag IS NOT DISTINCT FROM 's' AND NULLIF(b.tag,'s')='w' ORDER BY a.id,b.id",
            ])
            evidence=[]
            for sql in queries:
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall();rows=query(sql);assert len(rows)==len(expected),(sql,rows,expected)
                for observed,wanted in zip(rows,expected):
                    assert len(observed)==len(wanted),(sql,observed,wanted)
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        else:assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                path=root/('cte-inline-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]);assert path.read_text().startswith('LEMO_NATIVE_QUERY '),path
                explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3']);evidence.append({'sql':sql,'rows':len(rows),'saved_plan_explain':True})
            query('PREPARE cte_inline_parameter(integer) AS WITH s AS (SELECT id FROM business.items WHERE id<$1) SELECT a.id,b.id FROM s a JOIN s b ON a.id=b.id ORDER BY a.id')
            assert query('EXECUTE cte_inline_parameter(NULL)')==[];assert query('EXECUTE cte_inline_parameter(3)')==[['0','0'],['1','1'],['2','2']];query('DEALLOCATE cte_inline_parameter')
            query('CREATE SEQUENCE public.cte_inline_calls')
            query("CREATE FUNCTION public.cte_stable(integer) RETURNS integer LANGUAGE SQL STABLE AS 'SELECT $1+1'")
            rejected=[]
            for sql in [
                'WITH s AS (SELECT id,random() AS x FROM business.items) SELECT a.x,b.x FROM s a JOIN s b ON a.id=b.id',
                "WITH s AS (SELECT id,nextval('public.cte_inline_calls') AS n FROM business.items) SELECT a.n,b.n FROM s a JOIN s b ON a.id=b.id",
                'WITH s AS (SELECT id,public.cte_stable(id) AS n FROM business.items) SELECT a.n,b.n FROM s a JOIN s b ON a.id=b.id',
                'WITH RECURSIVE s AS (SELECT id FROM business.items UNION ALL SELECT id FROM s) SELECT * FROM s',
            ]:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors);rejected.append({'sql':sql,'message':errors[0]['M']})
            assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='cte_inline_calls'")==[[None]]
            rows,errors,_,_=client.query('WITH s AS (SELECT id,MOD(1,id-id) AS bad FROM business.items) SELECT a.bad,b.bad FROM s a JOIN s b ON a.id=b.id');assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            sql='WITH s AS (SELECT id,ABS(amount) AS x FROM business.items) SELECT a.x,b.x FROM s a JOIN s b ON a.id=b.id ORDER BY a.id'
            query('SET ROLE lemo_reader');baseline=query(sql);query('PREPARE cte_inline_acl AS '+sql);query('RESET ROLE');query('REVOKE EXECUTE ON FUNCTION pg_catalog.abs(bigint) FROM PUBLIC');query('SET ROLE lemo_reader')
            for request in [sql,'EXECUTE cte_inline_acl']:
                rows,errors,_,_=client.query(request);assert not rows and errors and errors[0]['C']=='42501',(request,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.abs(bigint) TO PUBLIC');query('SET ROLE lemo_reader');assert query('EXECUTE cte_inline_acl')==baseline;query('DEALLOCATE cte_inline_acl');query('RESET ROLE')
            (root/'cte-inline-acceptance.json').write_text(json.dumps({'queries':evidence,'rejected':rejected,'prepared_null':True,'volatile_sequence_untouched':True,'function_acl_cached':True,'error_zero_delivery':True,'comparison':'exact typed numeric values; no tolerance','workers':[worker_endpoint,peer_endpoint],'partitions':3,'implementation':'deterministic reference expansion; not shared materialization'},indent=2)+'\n')
            print('PASS deterministic multi-reference CTE inline, scope/NULL/duplicates/parameters/ACL/error guards',flush=True)
            return
        if args.case=='regression-means':
            source="(SELECT id,active,CASE WHEN id%5=0 THEN NULL WHEN id%3=0 THEN 2 ELSE 1 END AS y,CASE WHEN id%7=0 THEN NULL ELSE id%4 END AS x FROM business.items) t"
            queries=[
                'SELECT REGR_AVGX(y,x),REGR_AVGY(y,x),REGR_COUNT(y,x) FROM '+source,
                'SELECT active,REGR_AVGX(y,x),REGR_AVGY(y,x),SUM(id) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',
                'SELECT REGR_AVGX(DISTINCT y,x),REGR_AVGY(DISTINCT y,x) FROM '+source,
                'SELECT active,REGR_AVGX(DISTINCT y,x),REGR_AVGY(y,x) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',
                'SELECT active,REGR_AVGX(y,x) FILTER(WHERE id<9),REGR_AVGY(y,x) FILTER(WHERE id<9),COUNT(*) FROM '+source+' GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST',
                'SELECT REGR_AVGX(id,amount),REGR_AVGY(id,amount) FROM business.items WHERE false',
                'SELECT REGR_AVGX(id,amount),REGR_AVGY(id,amount) FROM business.items WHERE id=1',
                'SELECT REGR_AVGX(NULL::DOUBLE PRECISION,id),REGR_AVGY(id,NULL::DOUBLE PRECISION) FROM business.items',
                'SELECT REGR_AVGX(CAST(id AS SMALLINT),CAST(amount AS REAL)),REGR_AVGY(CAST(id AS NUMERIC(18,2)),amount) FROM business.items',
                'SELECT active,REGR_AVGX(id,amount) FROM business.items GROUP BY active HAVING REGR_AVGX(id,amount)>0 ORDER BY active NULLS FIRST',
                'SELECT a.id,(SELECT REGR_AVGX(b.id,b.amount) FROM business.items b WHERE b.id=a.id AND b.id<3) AS m FROM business.items a WHERE a.id<5 ORDER BY a.id',
                'WITH q AS MATERIALIZED (SELECT active,REGR_AVGY(id,amount) AS m FROM business.items GROUP BY active) SELECT a.m,b.m FROM q a JOIN q b ON a.active IS NOT DISTINCT FROM b.active ORDER BY a.m,b.m',
            ]
            for spec in ['','PARTITION BY active','PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id%3 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING','PARTITION BY active ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING']:
                queries.append('SELECT id,REGR_AVGX(y,x) OVER('+spec+'),REGR_AVGY(y,x) OVER('+spec+') FROM '+source+' ORDER BY id')
            queries.append('SELECT id,REGR_AVGX(y,x) OVER w,REGR_AVGY(y,x) OVER w,ROW_NUMBER() OVER w FROM '+source+' WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id')
            evidence=[]
            for sql in queries:
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall();actual=query(sql);assert len(actual)==len(expected),(sql,actual,expected)
                for row,wanted in zip(actual,expected):
                    for value,reference in zip(row,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):assert math.isclose(float(value),reference,rel_tol=1e-12,abs_tol=1e-12),(sql,value,reference)
                        else:assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                path=root/('regression-means-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3']);assert 'partial/merge' not in physical,(sql,physical)
                saved=root/('regression-means-'+str(len(evidence))+'.txt');saved.write_text(physical);evidence.append({'sql':sql,'rows':len(actual),'physical_plan':str(saved)})
            for function,field in [('REGR_AVGX','x'),('REGR_AVGY','y')]:
                observed=float(query('SELECT '+function+'(DISTINCT y,x) FROM '+source)[0][0]);expected=db.execute('SELECT AVG('+field+') FROM (SELECT DISTINCT y::DOUBLE y,x::DOUBLE x FROM '+source.replace('business.items',"read_parquet("+literal(typed)+")")+' WHERE x IS NOT NULL AND y IS NOT NULL) p').fetchone()[0]
                assert math.isclose(observed,expected,rel_tol=1e-12,abs_tol=1e-12),(observed,expected)
                native_baseline('SELECT '+function+'(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items')
                rows,errors,_,_=client.query('SELECT '+function+'(MOD(1,id-id),amount) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            assert query('SELECT REGR_AVGX(id,amount),REGR_AVGY(id,amount) FROM business.items WHERE false')==[[None,None]]
            query('PREPARE regression_means_argument(double precision) AS SELECT REGR_AVGX(id,$1),REGR_AVGY(id,$1) FROM business.items')
            assert query('EXECUTE regression_means_argument(NULL)')==[[None,None]];assert query('EXECUTE regression_means_argument(1)')[0][0]=='1';query('DEALLOCATE regression_means_argument')
            rows,errors,desc,_=client.query('SELECT REGR_AVGX(id,amount) AS m FROM business.items');assert not errors and desc;offset=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,offset+6)[0]==701
            native_baseline('SELECT REGR_AVGX(id,amount) FILTER(WHERE id<4) OVER() FROM business.items')
            for sql in ['SELECT REGR_AVGX(label,id) FROM business.items','SELECT REGR_AVGY(id) FROM business.items','SELECT REGR_AVGY(DISTINCT id,amount) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            for function in ['regr_avgx','regr_avgy']:
                query('SET ROLE lemo_reader');query('PREPARE regression_means_acl AS SELECT '+function+'(id,amount) FROM business.items');baseline=query('EXECUTE regression_means_acl');query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) FROM PUBLIC');query('SET ROLE lemo_reader')
                for denied in ['SELECT '+function+'(id,amount) FROM business.items','EXECUTE regression_means_acl']:
                    rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) TO PUBLIC');query('SET ROLE lemo_reader');assert query('EXECUTE regression_means_acl')==baseline;query('DEALLOCATE regression_means_acl');query('RESET ROLE')
            (root/'regression-means-acceptance.json').write_text(json.dumps({'queries':evidence,'distinct_pair_formula':True,'parameters_checked':True,'function_acl_checked':True,'describe_oid':701,'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')
            print('PASS regression means pair NULL/DISTINCT/FILTER/window/empty/ACL',flush=True)
            return
        if args.case=='regr-count':
            source="(SELECT id,active,CASE WHEN id%5=0 THEN NULL WHEN id%3=0 THEN 2 ELSE 1 END AS x,CASE WHEN id%7=0 THEN NULL ELSE id%4 END AS y FROM business.items) t"
            queries=[
                ('SELECT REGR_COUNT(x,y),REGR_COUNT(y,x),COUNT(*) FROM '+source,True),
                ('SELECT active,REGR_COUNT(x,y),SUM(id) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',True),
                ('SELECT REGR_COUNT(DISTINCT x,y),REGR_COUNT(DISTINCT x,id) FROM '+source,False),
                ('SELECT active,REGR_COUNT(DISTINCT x,y),REGR_COUNT(x,y) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',False),
                ('SELECT active,REGR_COUNT(x,y) FILTER(WHERE id<9),COUNT(*) FROM '+source+' GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST',False),
                ('SELECT REGR_COUNT(id,amount) FROM business.items WHERE false',True),
                ('SELECT REGR_COUNT(id,amount) FROM business.items WHERE id=1',True),
                ('SELECT REGR_COUNT(NULL::DOUBLE PRECISION,id),REGR_COUNT(id,NULL::DOUBLE PRECISION) FROM business.items',True),
                ('SELECT REGR_COUNT(CAST(id AS SMALLINT),CAST(amount AS REAL)) FROM business.items',True),
                ('SELECT REGR_COUNT(CAST(id AS NUMERIC(18,2)),amount) FROM business.items',True),
                ('SELECT active,REGR_COUNT(id,amount) FROM business.items GROUP BY active HAVING REGR_COUNT(id,amount)>1 ORDER BY active NULLS FIRST',True),
                ('SELECT a.id,(SELECT REGR_COUNT(b.id,b.amount) FROM business.items b WHERE b.id=a.id AND b.id<3) AS n FROM business.items a WHERE a.id<5 ORDER BY a.id',False),
                ('WITH q AS MATERIALIZED (SELECT active,REGR_COUNT(id,amount) AS n FROM business.items GROUP BY active) SELECT a.n,b.n FROM q a JOIN q b ON a.active IS NOT DISTINCT FROM b.active ORDER BY a.n,b.n',True),
            ]
            for spec in ['','PARTITION BY active','PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id%3 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING','PARTITION BY active ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING']:
                queries.append(('SELECT id,REGR_COUNT(x,y) OVER('+spec+'),COUNT(*) OVER('+spec+') FROM '+source+' ORDER BY id',False))
            queries.append(('SELECT id,REGR_COUNT(x,y) OVER w,ROW_NUMBER() OVER w FROM '+source+' WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id',False))
            evidence=[]
            for sql,partial in queries:
                # DuckDB 1.4.3 loses REGR_COUNT's zero in this decorrelated
                # scalar shape; use the independent pair-count formula there.
                oracle=sql.replace('REGR_COUNT(b.id,b.amount)','COUNT(CASE WHEN b.id IS NOT NULL AND b.amount IS NOT NULL THEN 1 END)').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                path=root/('regr-count-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3'])
                if partial and 'WHERE false' not in sql:assert 'partial/merge' in physical,(sql,physical)
                saved=root/('regr-count-'+str(len(evidence))+'.txt');saved.write_text(physical)
                evidence.append({'sql':sql,'rows':len(actual),'physical_plan':str(saved),'partial_merge_expected':partial})
            pair_count='COUNT(CASE WHEN x IS NOT NULL AND y IS NOT NULL THEN 1 END)'
            assert query('SELECT REGR_COUNT(x,y) FROM '+source)==query('SELECT '+pair_count+' FROM '+source)
            assert query('SELECT REGR_COUNT(DISTINCT x,y) FROM '+source)==query('SELECT COUNT(x,y) FROM (SELECT DISTINCT x,y FROM '+source+') d')
            assert query('SELECT REGR_COUNT(id,amount) FROM business.items WHERE false')==[['0']]
            for sql in ['SELECT REGR_COUNT(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items','SELECT REGR_COUNT(id,MOD(1,id-id)) FILTER(WHERE id<0) FROM business.items']:
                assert query(sql)==[['0']],sql
            rows,errors,_,_=client.query('SELECT REGR_COUNT(id,MOD(1,id-id)) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            query('PREPARE regr_count_argument(double precision) AS SELECT REGR_COUNT(id,$1) FROM business.items')
            assert query('EXECUTE regr_count_argument(NULL)')==[['0']]
            assert query('EXECUTE regr_count_argument(1)')==query('SELECT COUNT(id) FROM business.items');query('DEALLOCATE regr_count_argument')
            rows,errors,desc,_=client.query('SELECT REGR_COUNT(id,amount) AS n FROM business.items');assert not errors and desc,(errors,desc)
            offset=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,offset+6)[0]==20
            for sql in ['SELECT REGR_COUNT(label,id) FROM business.items','SELECT REGR_COUNT(id) FROM business.items','SELECT REGR_COUNT(id,amount) FILTER(WHERE id<4) OVER() FROM business.items','SELECT REGR_COUNT(DISTINCT id,amount) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');query('PREPARE regr_count_acl AS SELECT REGR_COUNT(id,amount) FROM business.items');baseline=query('EXECUTE regr_count_acl');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.regr_count(double precision,double precision) FROM PUBLIC');query('SET ROLE lemo_reader')
            for denied in ['SELECT REGR_COUNT(id,amount) FROM business.items','EXECUTE regr_count_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.regr_count(double precision,double precision) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE regr_count_acl')==baseline;query('DEALLOCATE regr_count_acl');query('RESET ROLE')
            (root/'regr-count-acceptance.json').write_text(json.dumps({'queries':evidence,'pair_null_formula_checked':True,'distinct_pair_domain_checked':True,'filter_errors_suppressed':True,'error_zero_delivery':True,'parameters_checked':True,'describe_oid':20,'function_acl_checked':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')
            print('PASS REGR_COUNT pair NULLs, DISTINCT/FILTER/partial merge, windows, correlated empty and ACL',flush=True)
            return
        if args.case=='correlation':
            source='(SELECT id,active,CASE WHEN id%3=0 THEN NULL ELSE CAST(id%5 AS DOUBLE PRECISION) END AS x,CASE WHEN id%7=0 THEN NULL ELSE CAST(amount%73 AS DOUBLE PRECISION) END AS y FROM business.items) s'
            queries=[
                'SELECT CORR(id,amount),CORR(id,-amount),COVAR_POP(id,amount),COUNT(*) FROM business.items',
                'SELECT CORR(x,y),CORR(y,x),COUNT(x,y),COUNT(*) FROM '+source,
                'SELECT active,CORR(x,y),COUNT(*) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',
                'SELECT active,CORR(DISTINCT x,y),CORR(DISTINCT x,x),SUM(x) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',
                'SELECT active,CORR(x,y) FILTER(WHERE id<9),CORR(x,1),COUNT(*) FROM '+source+' GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST',
                'SELECT CORR(id,amount) FROM business.items WHERE id<0',
                'SELECT CORR(id,amount) FROM business.items WHERE id=1',
                'SELECT CORR(NULL::DOUBLE PRECISION,id),CORR(id,NULL::DOUBLE PRECISION) FROM business.items',
                'SELECT CORR(id,1),CORR(1,amount),CORR(1,1) FROM business.items',
                'SELECT CORR(CAST(id AS SMALLINT),CAST(amount AS REAL)),CORR(CAST(id AS NUMERIC(18,2)),amount) FROM business.items',
                'SELECT active,CORR(x,y) FROM '+source+' GROUP BY active HAVING CORR(x,y)>0 ORDER BY active NULLS FIRST',
                'SELECT CORR(DISTINCT x,y),CORR(x,y) FROM (SELECT x,y FROM '+source+' UNION ALL SELECT x,y FROM '+source+') d',
                'SELECT CORR(a.id,b.amount),COUNT(*) FROM business.items a JOIN business.items b ON a.id%3=b.id%3',
            ]
            for spec in ['','PARTITION BY active','PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id%3 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING','PARTITION BY active ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING']:
                queries.append('SELECT id,CORR(x,y) OVER('+spec+'),CORR(x,1) OVER('+spec+'),COUNT(*) OVER('+spec+') FROM '+source+' ORDER BY id')
            queries.append('SELECT id,CORR(x,y) OVER w,COVAR_POP(x,y) OVER w,ROW_NUMBER() OVER w FROM '+source+' WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id')
            evidence=[]
            for sql in queries:
                native=sql.replace('COUNT(x,y)','COUNT(CASE WHEN x IS NOT NULL AND y IS NOT NULL THEN 1 END)').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=db.execute(native).fetchall();rows=query(sql);assert len(rows)==len(expected),(sql,rows,expected)
                for observed,wanted in zip(rows,expected):
                    assert len(observed)==len(wanted),(sql,observed,wanted)
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):assert value is not None and (math.isnan(float(value)) if math.isnan(reference) else math.isclose(float(value),reference,rel_tol=1e-9,abs_tol=1e-12)),(sql,value,reference)
                        else:assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                path=root/('correlation-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3']);assert 'partial/merge' not in physical,(sql,physical)
                output=root/('correlation-'+str(len(evidence))+'.txt');output.write_text(physical);evidence.append({'sql':sql,'rows':len(rows),'complete_input':True,'physical_plan':str(output)})
            # Independent positive/negative affine data and native zero-variance behavior.
            finite=query('SELECT CORR(id,2*id),CORR(id,-2*id) FROM business.items WHERE id BETWEEN 1 AND 3')
            assert len(finite)==1 and math.isclose(float(finite[0][0]),1) and math.isclose(float(finite[0][1]),-1),finite
            native_baseline('SELECT CORR(id,amount) FROM business.items WHERE id=1')
            native_baseline('SELECT CORR(id,1),CORR(1,id) FROM business.items')
            native_baseline('SELECT CORR(x,y) FROM (VALUES (1::DOUBLE PRECISION,1::DOUBLE PRECISION),(2,1)) t(x,y)')
            native_baseline('SELECT CORR(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items')
            rows,errors,_,_=client.query('SELECT CORR(MOD(1,id-id),amount) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            for token in ['NaN','Infinity','-Infinity']:
                native_baseline("SELECT CORR(id,CAST('"+token+"' AS DOUBLE PRECISION)) FROM business.items")
            query('PREPARE correlation_parameter(double precision) AS SELECT CORR(id,$1) FROM business.items')
            assert query('EXECUTE correlation_parameter(NULL)')==[[None]];native_baseline('EXECUTE correlation_parameter(1)');query('DEALLOCATE correlation_parameter')
            rows,errors,description,_=client.query('SELECT CORR(id,amount) FROM business.items');assert not errors;offset=description.index(b'\0',2)+1;oid=struct.unpack_from('!I',description,offset+6)[0];assert oid==701,oid
            native_baseline('SELECT CORR(id,amount) FILTER(WHERE active) OVER() FROM business.items')
            for sql,state in [('SELECT CORR(id) FROM business.items','42883'),('SELECT CORR(id,amount,id) FROM business.items','42883'),('SELECT CORR(DISTINCT id,amount) OVER() FROM business.items','0A000')]:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']==state,(sql,rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            sql='SELECT CORR(id,amount) FROM business.items';query('SET ROLE lemo_reader');baseline=query(sql);query('PREPARE correlation_acl AS '+sql);query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.corr(double precision,double precision) FROM PUBLIC');query('SET ROLE lemo_reader')
            for request in [sql,'EXECUTE correlation_acl']:
                rows,errors,_,_=client.query(request);assert not rows and errors and errors[0]['C']=='42501',(request,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.corr(double precision,double precision) TO PUBLIC');query('SET ROLE lemo_reader')
            assert query('EXECUTE correlation_acl')==baseline;query('DEALLOCATE correlation_acl');query('RESET ROLE')
            (root/'correlation-acceptance.json').write_text(json.dumps({'queries':evidence,'independent_affine':True,'single_pair':'NaN','zero_variance':'NaN','prepared_null':True,'describe_oid':oid,'distinct_filter_error_guard':True,'error_zero_delivery':True,'function_acl_cached':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'floating_comparison':{'rel_tol':1e-9,'abs_tol':1e-12},'nonfinite_policy':'fixed DuckDB results/errors; NaN preserved'},indent=2)+'\n')
            print('PASS pairwise CORR, NULL/zero variance, DISTINCT/FILTER, windows and cached ACL',flush=True)
            return
        if args.case=='covariance':
            source='(SELECT id,active,CASE WHEN id%3=0 THEN NULL ELSE CAST(id AS DOUBLE PRECISION) END AS x,CASE WHEN id%5=0 THEN NULL ELSE CAST(amount AS DOUBLE PRECISION) END AS y FROM business.items) s'
            covariance_queries=[
                'SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount),COUNT(id,amount) FROM business.items',
                'SELECT COVAR_SAMP(x,y),COVAR_POP(x,y),COUNT(x,y),COUNT(*) FROM '+source,
                'SELECT active,COVAR_SAMP(x,y),COVAR_POP(x,y),COUNT(*) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',
                'SELECT active,COVAR_SAMP(DISTINCT x,y),COVAR_POP(DISTINCT x,y),SUM(x) FROM '+source+' GROUP BY active ORDER BY active NULLS FIRST',
                'SELECT active,COVAR_SAMP(x,y) FILTER(WHERE id<9),COVAR_POP(x,y) FILTER(WHERE id<9),COUNT(*) FROM '+source+' GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST',
                'SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount) FROM business.items WHERE id<0',
                'SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount) FROM business.items WHERE id=1',
                'SELECT COVAR_SAMP(NULL::DOUBLE PRECISION,id),COVAR_POP(id,NULL::DOUBLE PRECISION) FROM business.items',
                'SELECT COVAR_SAMP(CAST(id AS SMALLINT),CAST(amount AS REAL)),COVAR_POP(CAST(id AS NUMERIC(18,2)),amount) FROM business.items',
                'SELECT active,COVAR_SAMP(id,amount) FROM business.items GROUP BY active HAVING COVAR_SAMP(id,amount)>0 ORDER BY active NULLS FIRST',
            ]
            for spec in ['','PARTITION BY active','PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id%3 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING','PARTITION BY active ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING']:
                covariance_queries.append('SELECT id,COVAR_SAMP(x,y) OVER('+spec+'),COVAR_POP(x,y) OVER('+spec+'),COUNT(*) OVER('+spec+') FROM '+source+' ORDER BY id')
            covariance_queries.append('SELECT id,COVAR_SAMP(x,y) OVER w,COVAR_POP(x,y) OVER w,ROW_NUMBER() OVER w FROM '+source+' WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id')
            evidence=[]
            for sql in covariance_queries:
                native=sql.replace('COUNT(id,amount)','COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN 1 END)').replace('COUNT(x,y)','COUNT(CASE WHEN x IS NOT NULL AND y IS NOT NULL THEN 1 END)').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=db.execute(native).fetchall();rows=query(sql);assert len(rows)==len(expected),(sql,rows,expected)
                for observed,wanted in zip(rows,expected):
                    assert len(observed)==len(wanted),(sql,observed,wanted)
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):assert math.isnan(float(value)) if math.isnan(reference) else math.isclose(float(value),reference,rel_tol=1e-9,abs_tol=1e-12),(sql,value,reference)
                        else:assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                path=root/('covariance-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3'])
                assert 'partial/merge' not in physical,(sql,physical)
                output=root/('covariance-'+str(len(evidence))+'.txt');output.write_text(physical)
                evidence.append({'sql':sql,'rows':len(rows),'complete_input':True,'physical_plan':str(output)})
            assert query('SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount) FROM business.items WHERE id=1')==[[None,'0']]
            for function in ['COVAR_SAMP','COVAR_POP']:
                sql='SELECT '+function+'(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items'
                native_baseline(sql)
                rows,errors,_,_=client.query('SELECT '+function+'(MOD(1,id-id),amount) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'].lower(),(rows,errors)
            query('PREPARE covariance_parameter(double precision) AS SELECT COVAR_SAMP(id,$1),COVAR_POP(id,$1) FROM business.items')
            assert query('EXECUTE covariance_parameter(NULL)')==[[None,None]];assert query('EXECUTE covariance_parameter(1)')==[['0','0']];query('DEALLOCATE covariance_parameter')
            rows,errors,description,_=client.query('SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount) FROM business.items');assert not errors;offset=2;oids=[]
            for _ in range(struct.unpack_from('!H',description)[0]):offset=description.index(b'\0',offset)+1;oids.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
            assert oids==[701,701],oids
            for sql in ['SELECT COVAR_SAMP(id) FROM business.items','SELECT COVAR_POP(id,amount,id) FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42883',(sql,rows,errors)
            for sql in ['SELECT COVAR_SAMP(DISTINCT id,amount) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
            native_baseline('SELECT COVAR_POP(id,amount) FILTER(WHERE active) OVER() FROM business.items')
            # Independent finite formula: x=1,2,3 and y=2*x gives sample=2, population=4/3.
            finite=query('SELECT COVAR_SAMP(id,2*id),COVAR_POP(id,2*id) FROM business.items WHERE id BETWEEN 1 AND 3')
            assert len(finite)==1 and math.isclose(float(finite[0][0]),2) and math.isclose(float(finite[0][1]),4/3),finite
            for token in ['NaN','Infinity','-Infinity']:
                nonfinite=query("SELECT COVAR_SAMP(id,CAST('"+token+"' AS DOUBLE PRECISION)),COVAR_POP(id,CAST('"+token+"' AS DOUBLE PRECISION)) FROM business.items")
                assert len(nonfinite)==1 and all(math.isnan(float(v)) for v in nonfinite[0]),(token,nonfinite)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            for function in ['covar_samp','covar_pop']:
                sql='SELECT '+function+'(id,amount) FROM business.items'
                query('SET ROLE lemo_reader');baseline=query(sql);query('PREPARE covariance_acl AS '+sql);query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) FROM PUBLIC');query('SET ROLE lemo_reader')
                for request in [sql,'EXECUTE covariance_acl']:
                    rows,errors,_,_=client.query(request);assert not rows and errors and errors[0]['C']=='42501',(request,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) TO PUBLIC');query('SET ROLE lemo_reader')
                assert query('EXECUTE covariance_acl')==baseline;query('DEALLOCATE covariance_acl');query('RESET ROLE')
            (root/'covariance-acceptance.json').write_text(json.dumps({'queries':evidence,'independent_formula':True,'function_acl_cached':True,'nonfinite_policy':'NaN for nonfinite multirow inputs; legacy Spark switch not migrated','single_pair':[None,0],'prepared_null':True,'describe_oids':oids,'distinct_filter_error_guard':True,'error_zero_delivery':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'floating_comparison':{'rel_tol':1e-9,'abs_tol':1e-12}},indent=2)+'\n')
            print('PASS sample/population covariance, pairwise NULL, DISTINCT/FILTER and native window combinations',flush=True)
            return
        if args.case=='local-distinct':
            queries=[
                'SELECT DISTINCT active,label FROM business.items ORDER BY active NULLS FIRST,label NULLS FIRST',
                'SELECT DISTINCT label,active FROM business.items ORDER BY label NULLS FIRST,active NULLS FIRST',
                'SELECT active,label FROM business.items GROUP BY active,label ORDER BY active NULLS FIRST,label NULLS FIRST',
                'SELECT DISTINCT COALESCE(active,FALSE) AS a,LEFT(label,1) AS b FROM business.items ORDER BY a,b NULLS FIRST',
                'SELECT DISTINCT CAST(id%3 AS SMALLINT) AS a,CAST(id%2 AS REAL) AS b,day FROM business.items ORDER BY a,b,day NULLS FIRST',
                'SELECT DISTINCT CAST(id*0.1 AS REAL) AS f,active FROM business.items ORDER BY f,active NULLS FIRST',
                'SELECT DISTINCT NULL::TEXT AS x,1 AS y FROM business.items',
                'SELECT DISTINCT NULL::TEXT AS x,1 AS y FROM business.items WHERE id<0',
                'SELECT DISTINCT active,label FROM business.items WHERE id<0 ORDER BY active NULLS FIRST,label NULLS FIRST',
                'SELECT DISTINCT id AS x,id AS x FROM business.items ORDER BY 1 LIMIT 4',
                'SELECT DISTINCT active,label FROM business.items ORDER BY active NULLS FIRST,label NULLS FIRST LIMIT 4 OFFSET 1',
                'SELECT DISTINCT active,label FROM (SELECT active,label FROM business.items UNION ALL SELECT active,label FROM business.items) s ORDER BY active NULLS FIRST,label NULLS FIRST',
                'SELECT DISTINCT l.active,r.label FROM business.items l LEFT JOIN business.items r ON l.id=r.id AND r.id<3 ORDER BY l.active NULLS FIRST,r.label NULLS FIRST',
            ]
            evidence=[]
            for sql in queries:
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()
                rows,errors,description,_=client.query(sql);assert not errors and len(rows)==len(expected),(sql,rows,expected,errors)
                offset=2;oids=[]
                for _ in range(struct.unpack_from('!H',description)[0]):
                    offset=description.index(b'\0',offset)+1;oids.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
                for observed,wanted in zip(rows,expected):
                    assert len(observed)==len(wanted),(sql,observed,wanted)
                    for index,(value,reference) in enumerate(zip(observed,wanted)):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float) and oids[index]==700:
                            parsed=struct.unpack('!f',struct.pack('!f',float(value)))[0]
                            assert parsed==reference or (math.isnan(parsed) and math.isnan(reference)),(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
                path=root/('local-distinct-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3'])
                if not sql.startswith('SELECT DISTINCT NULL::TEXT'):assert 'partial/merge' in physical,(sql,physical)
                output=root/('local-distinct-'+str(len(evidence))+'.txt');output.write_text(physical);evidence.append({'sql':sql,'rows':len(rows),'partial_merge':'partial/merge' in physical,'physical_plan':str(output)})
            query('PREPARE distinct_parameter(integer) AS SELECT DISTINCT $1 AS x,active FROM business.items ORDER BY x NULLS FIRST,active NULLS FIRST')
            assert query('EXECUTE distinct_parameter(NULL)')==query('SELECT DISTINCT NULL::INTEGER AS x,active FROM business.items ORDER BY x NULLS FIRST,active NULLS FIRST')
            assert query('EXECUTE distinct_parameter(1)')==query('SELECT DISTINCT 1 AS x,active FROM business.items ORDER BY x,active NULLS FIRST');query('DEALLOCATE distinct_parameter')
            for sql in ['SELECT DISTINCT CAST(id+40000 AS SMALLINT),active FROM business.items','SELECT DISTINCT active,MOD(1,id-id) FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            (root/'local-distinct-acceptance.json').write_text(json.dumps({'queries':evidence,'prepared_parameters':True,'numeric_comparison':'exact typed values; REAL parsed through binary32','error_zero_delivery':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS partition-local DISTINCT/group-only dedup, full-key merge, NULL/duplicates/empty and combinations',flush=True)
            return
        if args.case=='multi-group-partial':
            cases=[
                (['active', 'label'],'COUNT(*),COUNT(amount),COUNT(id,amount),SUM(id),MIN(day),MAX(id)',True),
                (['label', 'active'],'COUNT(id,label),SUM(amount),MIN(day),MAX(id)',True),
                (['COALESCE(active,FALSE)', 'LEFT(label,1)'],'COUNT(*),COUNT(id,label),SUM(id)',True),
                (['CAST(id%3 AS SMALLINT)', 'CAST(id%2 AS REAL)', 'active'],'COUNT(*),SUM(amount),MIN(day),MAX(id)',True),
                (['day', 'active'],'COUNT(*),SUM(amount),AVG(id)',True),
                (['active', 'label'],'BOOL_AND(active),BOOL_OR(active),COUNT(*)',True),
                (['CAST(id%3 AS REAL)', 'active'],'SUM(CAST(id AS REAL)),AVG(CAST(id AS REAL)),COUNT(*)',True),
                (['active', 'label'],'COUNT(DISTINCT id,amount),COUNT(*)',False),
                (['active', 'label'],'VAR_POP(id),COUNT(*)',False),
                (['active', 'label'],'AVG(CAST(amount AS NUMERIC(18,2))),COUNT(*)',False),
            ]
            evidence=[]
            def expected_rows(sql):
                native=sql.replace('COUNT(id,amount)','COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN 1 END)').replace('COUNT(id,label)','COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN 1 END)').replace('COUNT(DISTINCT id,amount)','COUNT(DISTINCT CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN (id,amount) END)')
                return db.execute(native.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()
            for group,aggregates,partial in cases:
                for empty in [False,True]:
                    sql='SELECT '+','.join(group)+','+aggregates+' FROM business.items'+(' WHERE id<0' if empty else '')+' GROUP BY '+','.join(group)+' ORDER BY '+','.join(str(i+1)+' NULLS FIRST' for i in range(len(group)))
                    expected=expected_rows(sql);rows=query(sql);assert len(rows)==len(expected),(sql,rows,expected)
                    for observed,wanted in zip(rows,expected):
                        assert len(observed)==len(wanted),(sql,observed,wanted)
                        for value,reference in zip(observed,wanted):
                            if reference is None:assert value is None,(sql,value,reference)
                            elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                            elif isinstance(reference,float):assert math.isclose(float(value),reference,rel_tol=1e-12,abs_tol=1e-12),(sql,value,reference)
                            elif isinstance(reference,(int,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                            else:assert value==str(reference),(sql,value,reference)
                    path=root/('multi-group-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                    physical=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3']);assert ('partial/merge' in physical)==partial,(sql,partial,physical)
                    output=root/('multi-group-'+str(len(evidence))+'.txt');output.write_text(physical);evidence.append({'sql':sql,'partial_merge':partial,'rows':len(rows),'physical_plan':str(output)})
            for sql in [
                'SELECT active,label,COUNT(id,MOD(1,id-id)) FROM business.items GROUP BY active,label HAVING COUNT(*)=0',
                'SELECT active,label,SUM(CAST(id+40000 AS SMALLINT)) FROM business.items GROUP BY active,label HAVING COUNT(*)=0',
                'SELECT CAST(id+40000 AS SMALLINT),active,COUNT(*) FROM business.items GROUP BY CAST(id+40000 AS SMALLINT),active',
            ]:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('PREPARE multi_group(integer) AS SELECT active,COALESCE($1,id),COUNT(*) FROM business.items GROUP BY active,COALESCE($1,id) ORDER BY 1 NULLS FIRST,2 NULLS FIRST')
            assert query('EXECUTE multi_group(NULL)')==query('SELECT active,id,COUNT(*) FROM business.items GROUP BY active,id ORDER BY 1 NULLS FIRST,2 NULLS FIRST')
            assert query('EXECUTE multi_group(1)')==query('SELECT active,1,COUNT(*) FROM business.items GROUP BY active ORDER BY active NULLS FIRST');query('DEALLOCATE multi_group')
            (root/'multi-group-partial-acceptance.json').write_text(json.dumps({'queries':evidence,'fallible_zero_delivery':True,'prepared_parameters':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS multi-key aggregate partial/merge, complete-only domains, typed/NULL/empty keys and errors',flush=True)
            return
        if args.case=='count-partial':
            queries=[
                ('SELECT COUNT(id,amount),COUNT(*),SUM(id) FROM business.items','SELECT COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN 1 END),COUNT(*),SUM(id) FROM business.items',True),
                ('SELECT active,COUNT(id,label),COUNT(*),SUM(id) FROM business.items GROUP BY active ORDER BY active NULLS FIRST','SELECT active,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN 1 END),COUNT(*),SUM(id) FROM business.items GROUP BY active ORDER BY active NULLS FIRST',True),
                ('SELECT COALESCE(active,FALSE),COUNT(id,label) FROM business.items GROUP BY COALESCE(active,FALSE) ORDER BY 1','SELECT COALESCE(active,FALSE),COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN 1 END) FROM business.items GROUP BY COALESCE(active,FALSE) ORDER BY 1',True),
                ('SELECT COUNT(id,amount),COUNT(*) FROM business.items WHERE id<0','SELECT COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN 1 END),COUNT(*) FROM business.items WHERE id<0',True),
                ('SELECT active,COUNT(id,label) FROM business.items WHERE id<0 GROUP BY active ORDER BY active NULLS FIRST','SELECT active,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN 1 END) FROM business.items WHERE id<0 GROUP BY active ORDER BY active NULLS FIRST',True),
                ('SELECT active,COUNT(id,label) FROM business.items GROUP BY active HAVING COUNT(id,label)>1 ORDER BY active NULLS FIRST','SELECT active,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN 1 END) FROM business.items GROUP BY active HAVING COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN 1 END)>1 ORDER BY active NULLS FIRST',True),
                ('SELECT active,COUNT(id,MOD(1,id-id)) FILTER(WHERE id<0),COUNT(*) FROM business.items GROUP BY active ORDER BY active NULLS FIRST','SELECT active,0::BIGINT,COUNT(*) FROM business.items GROUP BY active ORDER BY active NULLS FIRST',True),
                ('SELECT COUNT(NULL::INTEGER,MOD(1,id-id)) FROM business.items','SELECT 0::BIGINT FROM business.items LIMIT 1',True),
                ('SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM business.items','SELECT COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN 1 END),COUNT(DISTINCT CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN (id,amount) END) FROM business.items',False),
                ('SELECT active,COUNT(DISTINCT id,label) FROM business.items GROUP BY active ORDER BY active NULLS FIRST','SELECT active,COUNT(DISTINCT CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END) FROM business.items GROUP BY active ORDER BY active NULLS FIRST',False),
            ]
            evidence=[]
            for sql,oracle,partial in queries:
                expected=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in db.execute(oracle.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
                rows=query(sql);assert rows==expected,(sql,rows,expected)
                path=root/('count-partial-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                described=explain_native(['--native-query',path,'--shared-table','items='+str(typed),'--partitions','3'])
                assert ('partial/merge' in described)==partial,(sql,partial,described)
                physical=root/('count-partial-'+str(len(evidence))+'.txt');physical.write_text(described)
                evidence.append({'sql':sql,'rows':rows,'partial_merge':partial,'physical_plan':str(physical)})
            for sql in [
                'SELECT COUNT(CAST(id+40000 AS SMALLINT),label) FROM business.items',
                'SELECT COUNT(CAST(id+40000 AS SMALLINT),label) FROM business.items HAVING COUNT(*)=0',
                'SELECT COUNT(id,MOD(1,id-id)) FROM business.items HAVING COUNT(*)=0',
            ]:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('PREPARE partial_count(integer) AS SELECT COUNT(id,$1) FROM business.items')
            assert query('EXECUTE partial_count(NULL)')==[['0']]
            assert query('EXECUTE partial_count(1)')==query('SELECT COUNT(id) FROM business.items');query('DEALLOCATE partial_count')
            (root/'count-partial-acceptance.json').write_text(json.dumps({'queries':evidence,'fallible_having_zero_delivery':True,'prepared_null':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS ordinary multi-count partial/merge, complete DISTINCT domains, NULL/empty/FILTER and errors',flush=True)
            return
        if args.case=='window-multi-count':
            evidence=[]
            specs=[
                '',
                'PARTITION BY active',
                'PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW',
                'PARTITION BY active ORDER BY amount RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW',
                'PARTITION BY active ORDER BY id DESC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING',
                'PARTITION BY active ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING',
                'PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING',
            ]
            for arguments in [['id','label'],['id','label','active'],['CAST(id AS SMALLINT)','CAST(amount AS REAL)','day'],['NULL::INTEGER','label']]:
                for spec in specs:
                    sql='SELECT id,COUNT('+','.join(arguments)+') OVER('+spec+') AS n,COUNT(*) OVER('+spec+') AS total FROM business.items ORDER BY id'
                    native='COUNT(CASE WHEN '+' AND '.join('('+a+') IS NOT NULL' for a in arguments)+' THEN ('+','.join(arguments)+') END)'
                    oracle=sql.replace('COUNT('+','.join(arguments)+')',native).replace('business.items',"read_parquet("+literal(typed)+")")
                    expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                    rows=query(sql);assert rows==expected,(sql,rows,expected);evidence.append({'sql':sql,'rows':len(rows)})
            combinations=[
                ('SELECT id,COUNT(id,label) OVER w AS n,SUM(amount) OVER w AS total,RANK() OVER w AS r FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id','SELECT id,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END) OVER w AS n,SUM(amount) OVER w AS total,RANK() OVER w AS r FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id'),
                ('SELECT id,COUNT(id,label) OVER(PARTITION BY active),COUNT(id,day) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id','SELECT id,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END) OVER(PARTITION BY active),COUNT(CASE WHEN id IS NOT NULL AND day IS NOT NULL THEN (id,day) END) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id'),
                ('SELECT id,COUNT(id,label) OVER() FROM business.items WHERE id<0','SELECT id,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END) OVER() FROM business.items WHERE id<0'),
                ('SELECT l.id,COUNT(l.id,r.label) OVER(PARTITION BY l.active) FROM business.items l LEFT JOIN business.items r ON l.id=r.id AND r.id<3 ORDER BY l.id','SELECT l.id,COUNT(CASE WHEN l.id IS NOT NULL AND r.label IS NOT NULL THEN (l.id,r.label) END) OVER(PARTITION BY l.active) FROM business.items l LEFT JOIN business.items r ON l.id=r.id AND r.id<3 ORDER BY l.id'),
                ('SELECT id,COUNT(id,label) OVER() FROM (SELECT id,label FROM business.items UNION ALL SELECT id,label FROM business.items) s ORDER BY id','SELECT id,COUNT(CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END) OVER() FROM (SELECT id,label FROM business.items UNION ALL SELECT id,label FROM business.items) s ORDER BY id'),
            ]
            for sql,oracle in combinations:
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
                rows=query(sql);assert rows==expected,(sql,rows,expected);evidence.append({'sql':sql,'rows':len(rows)})
            query('PREPARE window_count(integer) AS SELECT id,COUNT(id,$1) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id')
            null_rows=query('EXECUTE window_count(NULL)');assert all(row[1]=='0' for row in null_rows),null_rows
            assert query('EXECUTE window_count(1)')==query('SELECT id,COUNT(id) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id');query('DEALLOCATE window_count')
            for sql in ['SELECT COUNT(DISTINCT id,label) OVER() FROM business.items','SELECT COUNT(id,label) FILTER(WHERE active) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
            rows,errors,_,_=client.query('SELECT COUNT(id,MOD(1,id-id)) OVER() FROM business.items')
            assert not rows and errors,(rows,errors)
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');baseline=query('SELECT COUNT(id,label) OVER() FROM business.items')
            query('PREPARE window_count_acl AS SELECT COUNT(id,label) OVER() FROM business.items');query('RESET ROLE')
            signature='pg_catalog.count("any","any")';query('REVOKE EXECUTE ON FUNCTION '+signature+' FROM PUBLIC');query('SET ROLE lemo_reader')
            for sql in ['EXECUTE window_count_acl','SELECT COUNT(id,label) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION '+signature+' TO PUBLIC');query('SET ROLE lemo_reader');assert query('EXECUTE window_count_acl')==baseline
            query('RESET ROLE');query('DEALLOCATE window_count_acl')
            (root/'window-multi-count-acceptance.json').write_text(json.dumps({'queries':evidence,'prepared_null':True,'acl_revoke_cached':True,'error_zero_delivery':True,'window_distinct_filter_rejected':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS window multi-argument COUNT across full/cumulative/moving/empty frames, combinations and ACL',flush=True)
            return
        if args.case=='multi-count':
            evidence=[]
            def check_count(arguments,distinct=False,group='',where='',predicate=''):
                marker='DISTINCT ' if distinct else ''
                aggregate='COUNT('+marker+','.join(arguments)+')'
                native='COUNT('+marker+'CASE WHEN '+' AND '.join('('+a+') IS NOT NULL' for a in arguments)+' THEN ('+','.join(arguments)+') ELSE NULL END)'
                if predicate:
                    aggregate+=' FILTER(WHERE '+predicate+')';native+=' FILTER(WHERE '+predicate+')'
                prefix=(group+',' if group else '')
                suffix=(' WHERE '+where if where else '')+(' GROUP BY '+group+' ORDER BY '+group+' NULLS FIRST' if group else '')
                sql='SELECT '+prefix+aggregate+' AS n,COUNT(*) AS total FROM business.items'+suffix
                oracle=('SELECT '+prefix+native+' AS n,COUNT(*) AS total FROM read_parquet('+literal(typed)+')'+suffix)
                expected=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                if 'MOD(' in sql:(root/'multi-count-filter.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                rows,errors,desc,_=client.query(sql);assert not errors and rows==expected,(sql,rows,expected,errors)
                evidence.append({'sql':sql,'rows':rows})
            for arguments in [['id','amount'],['amount','id'],['id','label','active'],['CAST(id AS SMALLINT)','CAST(amount AS REAL)','day'],['COALESCE(active,FALSE)','label'],['NULL::INTEGER','amount'],['id','NULL::TEXT'],['NULL::INTEGER','NULL::TEXT']]:
                for distinct in [False,True]:check_count(arguments,distinct)
            for distinct in [False,True]:
                check_count(['amount','label'],distinct,group='active')
                check_count(['id','amount'],distinct,where='id<0')
                check_count(['id','amount'],distinct,predicate='active')
                check_count(['MOD(1,id-id)','amount'],distinct,predicate='id<0')
            for sql in ['SELECT COUNT(id,MOD(1,id-id)) FROM business.items','SELECT COUNT(DISTINCT id,MOD(1,id-id)) FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            combinations=[
                ('SELECT active,COUNT(id,amount),COUNT(DISTINCT id,amount),COUNT(*) FROM business.items GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST','SELECT active,COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN (id,amount) END),COUNT(DISTINCT CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN (id,amount) END),COUNT(*) FROM business.items GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST'),
                ('SELECT COUNT(DISTINCT id,label),COUNT(DISTINCT label,active),COUNT(DISTINCT id),COUNT(*) FROM business.items','SELECT COUNT(DISTINCT CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END),COUNT(DISTINCT CASE WHEN label IS NOT NULL AND active IS NOT NULL THEN (label,active) END),COUNT(DISTINCT id),COUNT(*) FROM business.items'),
                ('SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM (SELECT id,amount FROM business.items UNION ALL SELECT id,amount FROM business.items) s','SELECT COUNT(CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN (id,amount) END),COUNT(DISTINCT CASE WHEN id IS NOT NULL AND amount IS NOT NULL THEN (id,amount) END) FROM (SELECT id,amount FROM business.items UNION ALL SELECT id,amount FROM business.items) s'),
                ('SELECT active,COUNT(DISTINCT id,label) FROM business.items GROUP BY active HAVING COUNT(DISTINCT id,label)>0 ORDER BY active NULLS FIRST','SELECT active,COUNT(DISTINCT CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END) FROM business.items GROUP BY active HAVING COUNT(DISTINCT CASE WHEN id IS NOT NULL AND label IS NOT NULL THEN (id,label) END)>0 ORDER BY active NULLS FIRST'),
                ('SELECT COUNT(l.id,r.label),COUNT(DISTINCT l.id,r.label) FROM business.items l LEFT JOIN business.items r ON l.id=r.id AND r.id<3','SELECT COUNT(CASE WHEN l.id IS NOT NULL AND r.label IS NOT NULL THEN (l.id,r.label) END),COUNT(DISTINCT CASE WHEN l.id IS NOT NULL AND r.label IS NOT NULL THEN (l.id,r.label) END) FROM business.items l LEFT JOIN business.items r ON l.id=r.id AND r.id<3'),
            ]
            for sql,oracle in combinations:
                expected=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in db.execute(oracle.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
                rows=query(sql);assert rows==expected,(sql,rows,expected);evidence.append({'sql':sql,'rows':rows})
            query('PREPARE multi_count(integer) AS SELECT COUNT(id,$1),COUNT(DISTINCT id,$1) FROM business.items')
            assert query('EXECUTE multi_count(NULL)')==[['0','0']]
            expected=query('SELECT COUNT(id),COUNT(DISTINCT id) FROM business.items')
            assert query('EXECUTE multi_count(1)')==expected;query('DEALLOCATE multi_count')
            rows,errors,desc,_=client.query('SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM business.items')
            assert not errors;offset=2;oids=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;oids.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert oids==[20,20],oids
            query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader')
            query('SET ROLE lemo_reader');baseline=query('SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM business.items')
            query('PREPARE count_acl AS SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM business.items');query('RESET ROLE')
            signature='pg_catalog.count("any","any")'
            query('REVOKE EXECUTE ON FUNCTION '+signature+' FROM PUBLIC');query('SET ROLE lemo_reader')
            for sql in ['EXECUTE count_acl','SELECT COUNT(id,amount) FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
            assert query('SELECT COUNT(id) FROM business.items');query('RESET ROLE')
            query('GRANT EXECUTE ON FUNCTION '+signature+' TO PUBLIC');query('SET ROLE lemo_reader');assert query('EXECUTE count_acl')==baseline
            query('RESET ROLE');query('DEALLOCATE count_acl')
            for sql in ['SELECT COUNT(oid,proname) FROM pg_catalog.pg_proc']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
            (root/'multi-count-acceptance.json').write_text(json.dumps({'queries':evidence,'prepared_null':True,'error_zero_delivery':True},indent=2)+'\n')
            print('PASS multi-argument COUNT ordinary/DISTINCT, typed NULL domains, FILTER and prepared parameters',flush=True)
            return
        if args.case in ('duplicate-labels','trace-contract'):
            def label_fields(data):
                count=struct.unpack_from('!H',data)[0];offset=2;fields=[]
                for _ in range(count):
                    end=data.index(b'\0',offset);name=data[offset:end].decode();offset=end+1
                    fields.append((name,struct.unpack_from('!I',data,offset+6)[0],struct.unpack_from('!i',data,offset+12)[0]));offset+=18
                return fields
            cases=[
                ('SELECT COUNT(id),COUNT(DISTINCT id) FROM business.items',['count','count']),
                ('SELECT 1,2 FROM business.items WHERE id<2 ORDER BY id',['?column?','?column?']),
                ('SELECT id AS x,amount AS x FROM business.items ORDER BY id LIMIT 5',['x','x']),
                ('SELECT id AS x,amount AS x,label AS "__result_f2" FROM business.items ORDER BY id LIMIT 5',['x','x','__result_f2']),
                ('SELECT id AS "重复",label AS "重复" FROM business.items WHERE id<3 ORDER BY id',['重复','重复']),
                ('SELECT id AS x,id AS x FROM business.items WHERE id<0',['x','x']),
                ('SELECT l.id,r.id FROM business.items l LEFT JOIN business.items r ON l.id=r.id WHERE l.id<3 ORDER BY l.id',['id','id']),
                ('SELECT s.a AS x,s.b AS x FROM (SELECT id AS a,amount AS b FROM business.items) s ORDER BY s.a LIMIT 4',['x','x']),
                ('SELECT id AS x,amount AS x FROM business.items WHERE id<2 UNION ALL SELECT id,amount FROM business.items WHERE id<2',['x','x']),
                ('SELECT id AS n,ROW_NUMBER() OVER(ORDER BY id) AS n FROM business.items WHERE id<4 ORDER BY id',['n','n']),
            ]
            evidence=[]
            query('BEGIN READ ONLY')
            for index,(sql,names) in enumerate(cases):
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                rows,errors,desc,_=client.query(sql);fields=label_fields(desc)
                assert not errors and Counter(map(tuple,rows))==Counter(map(tuple,expected)),(sql,rows,expected,errors)
                assert [f[0] for f in fields]==names,(sql,fields,names)
                statement=('labels'+str(index)).encode();portal=('labels_portal'+str(index)).encode()
                client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);statement_fields=label_fields(desc)
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);portal_fields=label_fields(desc)
                assert statement_fields==portal_fields==fields,(sql,statement_fields,portal_fields,fields)
                client.socket.sendall(packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,_,_=client.read_until(b'Z');assert not errors and Counter(map(tuple,rows))==Counter(map(tuple,expected)),(sql,rows,errors)
                client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
                evidence.append({'sql':sql,'fields':fields,'rows':len(rows)})
            query('COMMIT')
            query('BEGIN READ ONLY');query('DECLARE label_cursor CURSOR FOR SELECT id AS x,amount AS x FROM business.items ORDER BY id')
            rows,errors,desc,_=client.query('FETCH 2 FROM label_cursor');assert not errors and [f[0] for f in label_fields(desc)]==['x','x'],(rows,errors,desc)
            query('CLOSE label_cursor');query('COMMIT')
            rows,errors,_,_=client.query('SELECT id AS x,MOD(1,id-id) AS x FROM business.items')
            assert not rows and errors,(rows,errors)
            for sql in [
                'SELECT s.x FROM (SELECT id AS x,amount AS x FROM business.items) s',
                'SELECT id AS x,amount AS x FROM business.items ORDER BY x',
            ]:
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and errors[0]['C']=='42702',(sql,rows,errors)
            (root/'duplicate-labels-acceptance.json').write_text(json.dumps({'queries':evidence,'statement_portal_describe_equal':True,'cursor':True,'fallible_zero_delivery':True,'storage_names_unique':True},ensure_ascii=False,indent=2)+'\n')
            if args.case=='trace-contract':
                second=Client(sockets/'.s.PGSQL.55439');clients.append(second)
                def session_query(session,sql):
                    rows,errors,_,_=session.query(sql)
                    assert not errors,(sql,errors)
                    return rows
                def traced_sample(session,label):
                    assert session_query(session,'SELECT id FROM business.items ORDER BY id LIMIT 1')==[['0']]
                    identity=session_query(session,"SHOW lemo.session_last_query_id")[0][0]
                    assert identity.startswith('q-'), identity
                    trace_session_queries[label].append(identity)
                assert session_query(second,'SHOW trace')==[['off']]
                show_query_id = 'SHOW lemo.session_last_query_id'
                assert session_query(second, show_query_id) == [['']]
                query('SET trace=on')
                assert session_query(second, show_query_id) == [['']]
                assert session_query(second, 'SHOW trace') == [['off']]
                import concurrent.futures
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    jobs=[pool.submit(traced_sample,client,'on'),pool.submit(traced_sample,second,'off')]
                    for job in jobs:job.result()
                second_query_id = trace_session_queries['off'][-1]
                assert second_query_id != trace_session_queries['on'][-1]
                assert session_query(second, 'SELECT 1') == [['1']]
                assert session_query(second, show_query_id) == [[second_query_id]]
                query('SET trace=off')
                traced_sample(client,'off')
                query('BEGIN READ ONLY');query('SET LOCAL trace=on')
                assert query('SHOW trace')==[['on']]
                traced_sample(client,'on')
                query('ROLLBACK')
                assert query('SHOW trace')==[['off']]
                traced_sample(client,'off')
                query('BEGIN READ ONLY');query('SET LOCAL trace=on');query('COMMIT')
                assert query('SHOW trace')==[['off']]
                query('SET trace=on');query('RESET trace')
                assert query('SHOW trace')==[['off']]
                query('SET trace=on')
                client.socket.settimeout(30)
                rows,errors,_,_=client.query('SELECT FROM')
                assert not rows and errors and errors[0]['C']=='42601',(rows,errors)
                slow='SELECT SUM(s.value::double precision) FROM generate_series(1::bigint,1000000000::bigint) AS s(value)'
                query('EXPLAIN '+slow)
                trace_workers=[]
                for address,label in [(worker_endpoint,'worker'),(peer_endpoint,'worker-peer')]:
                    incarnation=next(t.split('=',1)[1] for t in (root/(label+'.log')).read_text().split() if t.startswith('incarnation='))
                    trace_workers.append((address,incarnation))
                client.socket.sendall(packet(b'Q',slow.encode()+b'\0'))
                deadline=time.monotonic()+10
                while not any(list(map(int,rpc(address,7,json.dumps(incarnation)).split()))[1]>0 for address,incarnation in trace_workers):
                    assert time.monotonic()<deadline,'Worker did not start cancellation sample'
                    time.sleep(.01)
                client.cancel();rows,errors,_,_=client.read_until(b'Z')
                assert not rows and errors and errors[0]['C']=='57014',(rows,errors)
                query("SET statement_timeout='150ms'")
                rows,errors,_,_=client.query(slow)
                assert not rows and errors and errors[0]['C']=='57014',(rows,errors)
                query('SET statement_timeout=0')
                assert query('SELECT id FROM business.items ORDER BY id LIMIT 1')==[['0']]
                query('SET trace=off');traced_sample(client,'off')
                disconnected=Client(sockets/'.s.PGSQL.55439');clients.append(disconnected)
                disconnected.socket.sendall(packet(b'Q',b'SELECT COUNT(*) FROM business.items\0'))
                disconnected.socket.close()
                (root/'trace-contract-acceptance.json').write_text(json.dumps({'sql':True,'prepared':True,'cursor':True,'parse_error':True,'execution_error':True,'active_cancel':True,'statement_timeout':True,'disconnect':True})+'\n')
                print('PASS trace contract SQL, prepared/Portal, execution/parse errors, cancel, timeout and disconnect',flush=True)
            print('PASS duplicate labels, internal identities, cached/Portal Describe, cursor and error delivery',flush=True)
            return
        if args.case=='count-arity-contract':
            rejected=[]
            for sql,state in [
                ('SELECT COUNT(ROW(id,amount)) FROM business.items','0A000'),
                ('SELECT COUNT(DISTINCT ROW(id,amount)) FROM business.items','0A000'),
            ]:
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and errors[0]['C']==state,(sql,rows,errors)
                rejected.append({'sql':sql,'sqlstate':state})
            # A row value containing NULLs is still a non-NULL tuple. It is
            # not Spark's multiple count arguments (any NULL excludes a row).
            domain='(VALUES (1,2),(1,2),(1,NULL),(NULL,2),(NULL,NULL),(2,3)) AS t(a,b)'
            row_count=db.execute('SELECT COUNT(DISTINCT (a,b)) FROM '+domain).fetchone()[0]
            spark_count=db.execute('SELECT COUNT(DISTINCT (a,b)) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL) FROM '+domain).fetchone()[0]
            assert (row_count,spark_count)==(5,2),(row_count,spark_count)
            assert db.execute('SELECT COUNT(*) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL) FROM '+domain).fetchone()[0]==3
            duplicate_sql='SELECT COUNT(id),COUNT(DISTINCT id) FROM business.items'
            rows,errors,_,_=client.query(duplicate_sql)
            assert not errors and rows,(rows,errors)
            assert query('SELECT COUNT(id) AS n,COUNT(DISTINCT id) AS ndv FROM business.items')==[[str(v) for v in db.execute('SELECT COUNT(id),COUNT(DISTINCT id) FROM read_parquet('+literal(typed)+')').fetchone()]]
            (root/'count-arity-contract.json').write_text(json.dumps({'rejected':rejected,'tuple_distinct':row_count,'all_arguments_nonnull_distinct':spark_count,'all_arguments_nonnull_count':3,'duplicate_output_name_supported':duplicate_sql,'status':'single ROW remains rejected; multi-argument COUNT covered by multi-count acceptance'},indent=2)+'\n')
            print('PASS multi-argument COUNT admission and tuple NULL semantic boundary',flush=True)
            return
        if args.case in ('native-sql-udf','sql-udf-contract','extension-assessment'):
            query('CREATE SEQUENCE public.udf_calls')
            definitions=[
                "CREATE FUNCTION public.udf_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+1'",
                "CREATE FUNCTION public.udf_null(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT COALESCE($1,7)'",
                "CREATE FUNCTION public.udf_explicit_nullable(integer) RETURNS integer LANGUAGE SQL IMMUTABLE "
                "CALLED ON NULL INPUT AS 'SELECT COALESCE($1,7)'",
                "CREATE FUNCTION public.udf_explicit_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE "
                "RETURNS NULL ON NULL INPUT AS 'SELECT $1+1'",
                "CREATE FUNCTION public.udf_volatile(bigint) RETURNS bigint LANGUAGE SQL VOLATILE AS $$SELECT nextval('public.udf_calls')+$1$$",
            ]
            for sql in definitions:query(sql)
            supported=[]
            for sql,expected in [
                ('SELECT public.udf_strict(id) FROM business.items ORDER BY id',[[str(row[0]+1)] for row in db.execute('SELECT id FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()]),
                ('SELECT public.udf_strict(NULL::INTEGER) FROM business.items',[[None]]*23),
                ('SELECT public.udf_null(id) FROM business.items ORDER BY id',[[str(row[0])] for row in db.execute('SELECT id FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()]),
                ('SELECT public.udf_null(NULL::INTEGER) FROM business.items',[['7']]*23),
                ('SELECT public.udf_explicit_nullable(NULL::INTEGER) FROM business.items WHERE id=0',[['7']]),
                ('SELECT public.udf_explicit_strict(NULL::INTEGER) FROM business.items WHERE id=0',[[None]]),
                ('SELECT public.udf_explicit_nullable(id),public.udf_explicit_strict(id) '
                 'FROM business.items WHERE id=1',[['1','2']]),
                ('SELECT public.udf_strict(1)',[['2']]),
            ]:
                actual=query(sql);assert actual==expected,(sql,actual,expected);supported.append({'sql':sql,'rows':len(actual)})
            query('DROP FUNCTION public.udf_null(integer)')
            removed_sql = 'SELECT public.udf_null(id) FROM business.items WHERE id=0'
            rows, errors, _, _ = client.query(removed_sql)
            assert not rows and errors and errors[0]['C'] == '42883', (removed_sql, rows, errors)
            failed('DROP FUNCTION public.udf_null(integer)', '42883')
            query('DROP FUNCTION IF EXISTS public.udf_null(integer)')
            query("CREATE FUNCTION public.udf_args(a integer,b integer DEFAULT 2) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT a+b'")
            query("CREATE FUNCTION public.udf_default_call(a integer,b integer DEFAULT public.udf_strict(1)) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT a+b'")
            argument_results=[]
            for sql,wanted in [
                ('SELECT public.udf_args(id) FROM business.items WHERE id=0',[['2']]),
                ('SELECT public.udf_args(id,4) FROM business.items WHERE id=1',[['5']]),
                ('SELECT public.udf_args(b=>5,a=>id) FROM business.items WHERE id=0',[['5']]),
                ('SELECT public.udf_args(b:=5,a:=id) FROM business.items WHERE id=0',[['5']]),
                ('SELECT public.udf_args(id,b=>3) FROM business.items WHERE id=0',[['3']]),
                ('SELECT public.udf_default_call(id) FROM business.items WHERE id=0',[['2']]),
            ]:
                actual=query(sql);assert actual==wanted,(sql,actual,wanted);argument_results.append({'sql':sql,'rows':actual})
            query("CREATE FUNCTION public.udf_strict(bigint) RETURNS bigint "
                  "LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+100::bigint'")
            try:
                assert query('SELECT public.udf_strict(id),public.udf_strict(id::bigint) '
                             'FROM business.items WHERE id=1') == [['2', '101']]
            finally:
                query('DROP FUNCTION public.udf_strict(bigint)')
            assert query('SELECT public.udf_strict(id) FROM business.items WHERE id=1') == [['2']]
            query("CREATE FUNCTION public.udf_nested(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT public.udf_strict($1)+2'")
            assert query('SELECT public.udf_nested(id) FROM business.items WHERE id=0')==[['3']]
            query('PREPARE udf_cached AS SELECT public.udf_nested(id) FROM business.items WHERE id=0')
            assert query('EXECUTE udf_cached')==[['3']]
            query("CREATE OR REPLACE FUNCTION public.udf_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+5'")
            assert query('EXECUTE udf_cached')==[['7']]
            query('DEALLOCATE udf_cached')
            if args.case=='native-sql-udf':
                for mode in ['force_generic_plan','force_custom_plan']:
                    query('SET plan_cache_mode='+mode)
                    statement=('native_udf_'+mode).encode()
                    client.socket.sendall(packet(b'P',statement+b'\0SELECT public.udf_nested($1::integer),public.udf_args(b=>5,a=>$1::integer) FROM business.items WHERE id=0\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                    _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,errors,description)
                    offset=2;oids=[]
                    for _ in range(struct.unpack('!H',description[:2])[0]):
                        offset=description.index(b'\0',offset)+1;oids.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
                    assert oids==[23,23],(mode,oids,description)
                    for value,wanted in [(b'1',[['8','6']]),(None,[[None,None]])]:
                        portal=(mode+('_null' if value is None else '_one')).encode()
                        encoded=struct.pack('!i',-1) if value is None else struct.pack('!I',len(value))+value
                        client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                        rows,errors,actual_description,_=client.read_until(b'Z');assert not errors and rows==wanted and actual_description==description,(mode,value,rows,errors,actual_description,description)
                        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
                    query('DEALLOCATE '+statement.decode())
                query('SET plan_cache_mode=auto')

            query('CREATE ROLE lemo_reader; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader; SET ROLE lemo_reader')
            query('PREPARE udf_acl AS SELECT public.udf_nested(id) FROM business.items WHERE id=0');assert query('EXECUTE udf_acl')==[['7']]
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION public.udf_strict(integer) FROM PUBLIC; SET ROLE lemo_reader')
            rows,errors,_,_=client.query('EXECUTE udf_acl');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION public.udf_strict(integer) TO PUBLIC; DEALLOCATE udf_acl; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
            rejected=['SELECT public.udf_volatile(amount) FROM business.items']
            for sql in rejected:
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
            assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='udf_calls'")==[[None]]
            (root/'sql-udf-contract.json').write_text(json.dumps({'definitions':definitions,'supported':supported,'argument_results':argument_results,'nested_result_checked':True,'cached_nested_definition_replacement_checked':True,'cached_nested_acl_checked':True,'rejected':rejected,'volatile_sequence_untouched':True,'status':'immutable inlineable SQL scalar expressions including default/named arguments; extended argument demand not checked'},indent=2)+'\n')
            if args.case=='native-sql-udf':
                print('PASS native immutable SQL UDF strict/default/named/nested/cache/ACL/Describe',root)
                return
            udf_supported=supported
            if args.case=='extension-assessment':
                query("CREATE FUNCTION public.sample_fake(internal) RETURNS tsm_handler LANGUAGE internal AS 'tsm_bernoulli_handler'")
                probes=[
                    ('recursive_union_all',"WITH RECURSIVE t(v) AS (SELECT id FROM business.items WHERE id=0 UNION ALL SELECT v+1 FROM t WHERE v<3) SELECT v FROM t"),
                    ('recursive_union_distinct',"WITH RECURSIVE t(v) AS (SELECT id FROM business.items WHERE id=0 UNION SELECT v FROM t) SELECT v FROM t"),
                    ('rows_from_zip',"SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN ROWS FROM(generate_series(1,2),generate_series(1,3)) s(x,y) WHERE a.id=0"),
                    ('rows_from_combined_ordinal',"SELECT a.id,s.x,s.y,s.n FROM business.items a CROSS JOIN ROWS FROM(generate_series(1,2),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n) WHERE a.id=0"),
                    ('unnest',"SELECT a.id,u.v FROM business.items a CROSS JOIN unnest(ARRAY[1,NULL,2]) u(v) WHERE a.id=0"),
                    # v27 admits mapped BERNOULLI at parse/descriptor level;
                    # standard Sample remains explicitly unsupported downstream.
                    # SYSTEM still fails before its TSM handler is invoked.
                    ('sample_custom_handler',"SELECT id FROM business.items TABLESAMPLE public.sample_fake (50)"),
                    ('sample_bernoulli_zero',"SELECT id FROM business.items TABLESAMPLE BERNOULLI (0)"),
                    ('sample_qualified_bernoulli_full',
                     "SELECT id FROM business.items TABLESAMPLE pg_catalog.bernoulli (100) REPEATABLE (0)"),
                    ('sample_system_zero', "SELECT id FROM business.items TABLESAMPLE SYSTEM (0)"),
                    ('sample_system_full_seed',"SELECT id FROM business.items TABLESAMPLE SYSTEM (100) REPEATABLE (1+2)"),
                    ('sample_derived',"SELECT id FROM (SELECT id FROM business.items TABLESAMPLE BERNOULLI (50) REPEATABLE (0)) s"),
                    ('sample_materialized_cte',"WITH s AS MATERIALIZED (SELECT id FROM business.items TABLESAMPLE SYSTEM (50)) SELECT id FROM s"),
                ]
                unused_recursive = (
                    'WITH RECURSIVE t(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM t WHERE v<3) '
                    'SELECT id FROM business.items WHERE id=0'
                )
                assert query(unused_recursive) == [['0']], unused_recursive
                supported=[]
                for sql,wanted in [
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v) WHERE a.id<4",
                     [(str(i), str(v)) for i in range(1, 4) for v in range(1, i + 1)]),
                    ("SELECT id,generate_series(1,3) FROM business.items WHERE id=0",[('0',str(i)) for i in range(1,4)]),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN generate_series(1,3) s(v) WHERE a.id=0",[('0',str(i)) for i in range(1,4)]),
                    ("SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN generate_series(1,3) WITH ORDINALITY s(v,n) WHERE a.id=0",[('0',str(i),str(i)) for i in range(1,4)]),
                ]:
                    assert Counter(map(tuple,query(sql)))==Counter(wanted),sql;supported.append(sql)
                for sql in [
                    "SELECT id FROM business.items TABLESAMPLE BERNOULLI (0)",
                    "SELECT id FROM business.items TABLESAMPLE pg_catalog.bernoulli (100) REPEATABLE (0)",
                    "SELECT id FROM (SELECT id FROM business.items TABLESAMPLE BERNOULLI (12.3456789) REPEATABLE (42)) s",
                    "WITH s AS MATERIALIZED (SELECT id FROM business.items TABLESAMPLE BERNOULLI (50)) SELECT id FROM s",
                    "SELECT id FROM business.items TABLESAMPLE BERNOULLI (0) WHERE FALSE LIMIT 0",
                ]:
                    wire=query("SELECT lemo_compile("+literal(sql)+")")[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'input_sample 1' in wire and 'sample_method 1' in wire,(sql,wire)
                    if '12.3456789' in sql:
                        assert '12.3456789' in wire,(sql,wire)
                # Parameterized Prepare/Describe must not execute its NULL placeholders.
                query('PREPARE sample_describe(double precision,bigint) AS SELECT id FROM business.items TABLESAMPLE BERNOULLI ($1) REPEATABLE ($2)')
                query('DEALLOCATE sample_describe')
                row_series_descriptors=[
                    "SELECT generate_series(1,id) FROM business.items",
                    "SELECT generate_series(1,id::bigint) FROM business.items",
                    "SELECT generate_series(1,COALESCE(id,0)) FROM business.items",
                    "SELECT generate_series(1,CASE WHEN id>0 THEN id ELSE 0 END) FROM business.items",
                    "SELECT generate_series(1,id) FROM business.items GROUP BY id",
                    "SELECT generate_series(1,id) FROM business.items ORDER BY id LIMIT 3 OFFSET 1",
                    "SELECT id FROM business.items GROUP BY id,generate_series(1,id)",
                    "SELECT count(*) OVER (PARTITION BY generate_series(1,id)) FROM business.items",
                ]
                for sql in row_series_descriptors:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'project_set 1' in wire,(sql,wire)
                scalar_series_descriptors=[
                    'SELECT generate_series(1,COALESCE(id,0)) FROM business.items',
                    'SELECT generate_series(1,greatest(id,1)) FROM business.items',
                    'SELECT generate_series(1,least(id,3)) FROM business.items',
                    'SELECT generate_series(1,CASE WHEN id IN (id,1,NULL) THEN 2 ELSE 0 END) FROM business.items',
                    'SELECT generate_series(1,CAST(label AS integer)) FROM business.items',
                    'SELECT generate_series(1,length(CAST(id::bigint AS text))) FROM business.items',
                    'SELECT generate_series(abs(-2),abs(-5))',
                    'SELECT generate_series(1,abs(id)) FROM business.items',
                    'SELECT generate_series(1,mod(id,3)) FROM business.items',
                    'SELECT generate_series(1,-id) FROM business.items WHERE id<0',
                    'SELECT generate_series(1,length(label)) FROM business.items',
                    "SELECT generate_series(1,length(replace(upper(label),'A','xyz'))) FROM business.items",
                    "SELECT generate_series(1,CASE WHEN label LIKE 'a%' THEN length(label) ELSE 0 END) FROM business.items",
                    'SELECT generate_series(1,CAST(id::double precision AS bigint)) FROM business.items',
                    'SELECT generate_series(1,CAST(power(id::double precision,2::double precision) AS bigint)) FROM business.items',
                    'SELECT generate_series(1,abs(generate_series(1,id))) FROM business.items',
                    'SELECT generate_series(1,abs(id)),generate_series(1,mod(id,3)) FROM business.items',
                    'SELECT generate_series(1,abs(NULL::integer))',
                    'SELECT generate_series(1,abs(id)) FROM business.items GROUP BY id',
                    'SELECT a.id,s.v,s.n FROM business.items a LEFT JOIN LATERAL generate_series(1,abs(a.id)) WITH ORDINALITY s(v,n) ON TRUE',
                    "SELECT s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,length(a.label)),generate_series(1,abs(a.id))) WITH ORDINALITY s(x,y,n)",
                ]
                for sql in scalar_series_descriptors:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'generator ' in wire,(sql,wire)
                for sql in [
                    'SELECT generate_series(1,(SELECT 3))',
                    'SELECT generate_series(1,count(*)::integer) FROM business.items',
                    'SELECT generate_series(1,row_number() OVER()) FROM business.items',
                    'SELECT generate_series(1,CAST(random()*3 AS integer))',
                    'SELECT generate_series(1,COALESCE(id,CAST(random()*3 AS integer))) FROM business.items',
                ]:
                    rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                    assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                arithmetic_series_descriptors=[
                    'SELECT generate_series(1+1,3*2,3-2)',
                    'SELECT generate_series(1::bigint+1,3::bigint*2,3::bigint-2)',
                    'SELECT generate_series(1,id+1) FROM business.items',
                    'SELECT generate_series(1,id-1) FROM business.items',
                    'SELECT generate_series(1,id*2) FROM business.items ORDER BY id LIMIT 3',
                    'SELECT generate_series(1,id+1) FROM business.items GROUP BY id',
                    'SELECT generate_series(1,generate_series(1,3)+1),generate_series(10,12)',
                    'SELECT generate_series(1,NULL::integer+1)',
                    'SELECT generate_series(1,id+2147483647) FROM business.items WHERE FALSE',
                    'SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id+1) WITH ORDINALITY s(v,n)',
                    'SELECT s.x,s.y,s.n FROM business.items a LEFT JOIN LATERAL ROWS FROM(generate_series(1,a.id+1),generate_series(10,12*2)) WITH ORDINALITY s(x,y,n) ON TRUE',
                ]
                for sql in arithmetic_series_descriptors:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'generator ' in wire,(sql,wire)
                lateral_series_forms=[
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,abs(a.id)) s(v)",
                     "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,abs(a.id)) AS v) s"),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id+1) s(v)",
                     "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id+1) AS v) s"),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v)",
                     "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s"),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN generate_series(1,a.id) s(v)",
                     "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s"),
                    ("SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL generate_series(1,a.id) s(v) ON s.v=a.id",
                     "SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s ON s.v=a.id"),
                    ("SELECT a.id,s.x FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id::bigint) s(x)",
                     "SELECT a.id,s.x FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id::bigint) AS x) s"),
                    ("SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) s(v) ON TRUE",
                     "SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL (SELECT generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) AS v) s ON TRUE"),
                    ("SELECT a.id,s.v,t.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v) CROSS JOIN LATERAL generate_series(1,s.v) t(v)",
                     "SELECT a.id,s.v,t.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s CROSS JOIN LATERAL (SELECT generate_series(1,s.v) AS v) t"),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT x.v FROM LATERAL generate_series(1,a.id) x(v)) s",
                     "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT x.v FROM LATERAL (SELECT generate_series(1,a.id) AS v) x) s"),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,3) s(v)",
                     "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,3) AS v) s"),
                ]
                for sql,derived in lateral_series_forms:
                    actual=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    expected=query('SELECT pg_catalog.lemo_compile('+literal(derived)+')')[0][0]
                    assert actual==expected and actual.startswith('LEMO_NATIVE_QUERY '),(sql,derived,actual,expected)
                for sql in [
                    "SELECT s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id/1) s(v)",
                ]:
                    rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                    assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                rows_from_forms=[
                    ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id+1),generate_series(10,12*2)) s(x,y)",
                     "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id+1) AS x,generate_series(10,12*2) AS y) s"),
                    ("SELECT s.x,s.y FROM ROWS FROM(generate_series(1,2),generate_series(10,12)) s(x,y)",
                     "SELECT s.x,s.y FROM (SELECT generate_series(1,2) AS x,generate_series(10,12) AS y) s"),
                    ("SELECT s.x,s.y,s.z FROM ROWS FROM(generate_series(1,2),generate_series(10::bigint,12),generate_series(NULL::bigint,20)) s(x,y,z)",
                     "SELECT s.x,s.y,s.z FROM (SELECT generate_series(1,2) AS x,generate_series(10::bigint,12) AS y,generate_series(NULL::bigint,20) AS z) s"),
                    ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10,12)) s(x,y)",
                     "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s"),
                    ("SELECT a.id,s.x,s.y FROM business.items a,ROWS FROM(generate_series(1,a.id),generate_series(10,12)) s(x,y)",
                     "SELECT a.id,s.x,s.y FROM business.items a,LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s"),
                    ("SELECT a.id,s.x,s.y FROM business.items a LEFT JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10,12)) s(x,y) ON s.x=a.id",
                     "SELECT a.id,s.x,s.y FROM business.items a LEFT JOIN LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s ON s.x=a.id"),
                    ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END),generate_series(10,12)) s(x,y)",
                     "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) AS x,generate_series(10,12) AS y) s"),
                    ("SELECT s.x,s.y FROM ROWS FROM(generate_series(1,3,0),generate_series(3,1)) s(x,y)",
                     "SELECT s.x,s.y FROM (SELECT generate_series(1,3,0) AS x,generate_series(3,1) AS y) s"),
                    ("SELECT s.x,s.y FROM ROWS FROM(generate_series(1,2),generate_series(1,2)) s(x,y)",
                     "SELECT s.x,s.y FROM (SELECT generate_series(1,2) AS x,generate_series(1,2) AS y) s"),
                    ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT z.x,z.y FROM LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10,12)) z(x,y)) s",
                     "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT z.x,z.y FROM LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) z) s"),
                ]
                for sql,derived in rows_from_forms:
                    actual=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    expected=query('SELECT pg_catalog.lemo_compile('+literal(derived)+')')[0][0]
                    assert actual==expected and actual.startswith('LEMO_NATIVE_QUERY '),(sql,derived,actual,expected)
                for sql in [
                    'SELECT s.x FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id/1),generate_series(10,12)) s(x,y)',
                    'SELECT * FROM ROWS FROM(generate_series(1,2),unnest(ARRAY[1,2])) s(x,y)',
                    'SELECT * FROM ROWS FROM('+','.join('generate_series(1,2)' for _ in range(33))+') s',
                ]:
                    rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                    assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                for with_lateral in [False,True]:
                    for mode in ['force_generic_plan','force_custom_plan']:
                        query('SET plan_cache_mode='+mode);statement=('rows_from_'+mode+str(int(with_lateral))).encode()
                        sql=('SELECT s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series($1::integer,a.id),generate_series(10::bigint,12)) s(x,y)' if with_lateral else 'SELECT s.x,s.y FROM ROWS FROM(generate_series($1::integer,3),generate_series(10::bigint,12)) s(x,y)')
                        client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                        _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,with_lateral,errors,description)
                        for i,value in enumerate([1,2,None]):
                            portal=statement+str(i).encode();raw=None if value is None else str(value).encode();encoded=struct.pack('!i',-1) if raw is None else struct.pack('!i',len(raw))+raw
                            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                            rows,errors,bound_description,_=client.read_until(b'Z');assert not rows and not errors and bound_description==description,(mode,with_lateral,value,rows,errors,bound_description,description)
                            client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
                        query('DEALLOCATE '+statement.decode())
                query('SET plan_cache_mode=auto')
                rows_from_ordinal_forms=[
                    ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(1,2),generate_series(10,12)) WITH ORDINALITY s(x,y,n)",1),
                    ("SELECT s.x,s.y,s.z,s.n FROM ROWS FROM(generate_series(1,2),generate_series(10::bigint,12),generate_series(100::bigint,103)) WITH ORDINALITY s(x,y,z,n) WHERE s.n>2",2),
                    ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(NULL::integer,2),generate_series(3::bigint,1)) WITH ORDINALITY s(x,y,n)",1),
                    ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(1,3,0),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)",1),
                    ("SELECT a.id,s.x,s.y,s.n FROM business.items a,ROWS FROM(generate_series(1,a.id),generate_series(10,a.id::bigint)) WITH ORDINALITY s(x,y,n)",1),
                    ("SELECT a.id,s.x,s.y,s.n FROM business.items a LEFT JOIN LATERAL ROWS FROM(generate_series(1,2),generate_series(10,a.id::bigint)) WITH ORDINALITY s(x,y,n) ON s.n>1",1),
                    ("SELECT a.id,s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)",1),
                    ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(1,2),generate_series(1,2)) WITH ORDINALITY s(x,y,n)",1),
                ]
                for sql,extra in rows_from_ordinal_forms:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'input_additional_generators '+str(extra) in wire and '__lemo_native_series_value' not in wire,(sql,wire)
                nested_ordinal_sql = (
                    'SELECT s.x FROM business.items a CROSS JOIN LATERAL '
                    '(SELECT z.x FROM LATERAL ROWS FROM(generate_series(1,2),generate_series(1,a.id)) '
                    'WITH ORDINALITY z(x,y,n)) s'
                )
                wire = query('SELECT pg_catalog.lemo_compile(' + literal(nested_ordinal_sql) + ')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'input_additional_generators 1' in wire, wire
                # The descriptor preserves the nested outer reference. The
                # native optimizer must still reject its unsupported scope.
                rows, errors, _, _ = client.query(nested_ordinal_sql)
                assert not rows and errors and errors[0]['C'] == '0A000', (nested_ordinal_sql, rows, errors)
                assert 'ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED' in errors[0]['M'], errors
                for sql in [
                    'SELECT * FROM ROWS FROM(generate_series(1,2),unnest(ARRAY[1,2])) WITH ORDINALITY s(x,y,n)',
                    'SELECT * FROM ROWS FROM('+','.join('generate_series(1,2)' for _ in range(33))+') WITH ORDINALITY s',
                ]:
                    rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                    assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                for with_lateral in [False,True]:
                    for mode in ['force_generic_plan','force_custom_plan']:
                        query('SET plan_cache_mode='+mode);statement=('rows_ordinal_'+mode+str(int(with_lateral))).encode()
                        sql=('SELECT s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series($1::integer,a.id),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)' if with_lateral else 'SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series($1::integer,3),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)')
                        client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                        _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,with_lateral,errors,description)
                        for i,value in enumerate([1,2,None]):
                            portal=statement+str(i).encode();raw=None if value is None else str(value).encode();encoded=struct.pack('!i',-1) if raw is None else struct.pack('!i',len(raw))+raw
                            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                            rows,errors,bound_description,_=client.read_until(b'Z');assert not rows and not errors and bound_description==description,(mode,with_lateral,value,rows,errors,bound_description,description)
                            client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
                        query('DEALLOCATE '+statement.decode())
                query('SET plan_cache_mode=auto')
                parallel_target_forms=[
                    ("SELECT generate_series(1,2) AS a,generate_series(10,12) AS b,generate_series(NULL::bigint,20) AS c",2,3),
                    ("SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y FROM business.items a ORDER BY a.id LIMIT 3 OFFSET 1",1,3),
                    ("SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y FROM business.items a ORDER BY x",1,2),
                    ("SELECT generate_series(1,2) AS x,generate_series(10,12) AS y,count(*) FROM business.items GROUP BY x,y",1,0),
                    ("SELECT generate_series(1,2) AS x,generate_series(10,12) AS y,row_number() OVER(PARTITION BY generate_series(1,2),generate_series(10,12)) FROM business.items",1,1),
                    ("SELECT generate_series(1,2) AS x,generate_series(1,2) AS y ORDER BY 1,2",1,2),
                    ("SELECT generate_series(1,3,0) AS x,generate_series(3,1) AS y",1,3),
                    ("SELECT s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s",1,3),
                ]
                for sql,extra,phase in parallel_target_forms:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'additional_generators '+str(extra) in wire and 'phase '+str(phase) in wire,(sql,wire)
                repeated_target='SELECT generate_series(1,2) AS a,generate_series(1,2) AS b'
                assert query('SELECT pg_catalog.lemo_compile('+literal(repeated_target)+')')[0][0].startswith('LEMO_NATIVE_QUERY ')
                layered_target_forms=[
                    ('SELECT generate_series(1,generate_series(1,3))',1),
                    ('SELECT generate_series(generate_series(1,3),generate_series(2,4))',1),
                    ('SELECT generate_series(1,generate_series(1,3)),generate_series(2,4)',1),
                    ('SELECT generate_series(1::bigint,generate_series(1::bigint,3))',1),
                    ('SELECT generate_series(1::bigint,generate_series(1,3)::bigint)',1),
                    ('SELECT 42 LIMIT (SELECT generate_series(1::bigint,generate_series(1::bigint,1)))',1),
                    ('SELECT generate_series(1,generate_series(1,2)) AS x,generate_series(10,12) FROM business.items a ORDER BY a.id LIMIT 3 OFFSET 1',1),
                    ('SELECT generate_series(1,generate_series(1,a.id)) AS x FROM business.items a ORDER BY x',1),
                    ('SELECT generate_series(1,2) AS a,generate_series(10,12) AS b FROM business.items GROUP BY a',1),
                    ('SELECT generate_series(1,generate_series(1,3)) AS a,generate_series(1,3) AS b FROM business.items GROUP BY a',2),
                    ('SELECT generate_series(1,3) AS a,generate_series(1,generate_series(1,3)) AS b FROM business.items GROUP BY a HAVING count(*)>0',1),
                    ('SELECT generate_series(1,generate_series(1,3)),row_number() OVER(PARTITION BY generate_series(1,3)) FROM business.items',1),
                    ('SELECT DISTINCT ON(a.id) a.id,generate_series(1,generate_series(1,3)) FROM business.items a ORDER BY a.id LIMIT 2',1),
                    ('SELECT generate_series(1,generate_series(NULL::integer,3)),generate_series(3,1)',1),
                    ('SELECT generate_series(1,generate_series(1,3,0)) FROM business.items a WHERE FALSE',1),
                ]
                for sql,extra_layers in layered_target_forms:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert 'additional_project_sets '+str(extra_layers) in wire,(sql,wire)
                for sql in [
                    'SELECT generate_series(1,generate_series(1,3)/1)',
                    'SELECT * FROM generate_series(1,generate_series(1,3))',
                    'SELECT generate_series(1,unnest(ARRAY[1,2]))',
                ]:
                    rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                    assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                for mode in ['force_generic_plan','force_custom_plan']:
                    query('SET plan_cache_mode='+mode);statement=('parallel_series_'+mode).encode()
                    sql='SELECT generate_series($1::integer,a.id) AS x,generate_series(10,12) AS y FROM business.items a'
                    client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                    _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,errors,description)
                    for i,value in enumerate([1,2,None]):
                        portal=statement+str(i).encode();raw=None if value is None else str(value).encode();encoded=struct.pack('!i',-1) if raw is None else struct.pack('!i',len(raw))+raw
                        client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                        rows,errors,bound_description,_=client.read_until(b'Z');assert not rows and not errors and bound_description==description,(mode,value,rows,errors,bound_description,description)
                        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
                    query('DEALLOCATE '+statement.decode())
                for mode in ['force_generic_plan','force_custom_plan']:
                    query('SET plan_cache_mode='+mode);statement=('layered_series_'+mode).encode()
                    sql='SELECT generate_series(1,abs(generate_series($1::integer,abs(a.id)))*2) AS x,generate_series(10,12) AS y FROM business.items a'
                    client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                    _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,errors,description)
                    for i,value in enumerate([1,2,None]):
                        portal=statement+str(i).encode();raw=None if value is None else str(value).encode();encoded=struct.pack('!i',-1) if raw is None else struct.pack('!i',len(raw))+raw
                        client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                        rows,errors,bound_description,_=client.read_until(b'Z');assert not rows and not errors and bound_description==description,(mode,value,rows,errors,bound_description,description)
                        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
                    query('DEALLOCATE '+statement.decode())
                query('SET plan_cache_mode=auto')
                ordinal_lateral_forms=[
                    "SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) WITH ORDINALITY s(v,n)",
                    "SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN generate_series(1,a.id) WITH ORDINALITY s(v,n)",
                    "SELECT a.id,s.v,s.n FROM business.items a LEFT JOIN LATERAL generate_series(1,a.id::bigint) WITH ORDINALITY s(v,n) ON s.v=a.id",
                    "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(a.id,1,-1) WITH ORDINALITY s(v,n) WHERE s.n>1",
                    "SELECT s.v,s.n FROM business.items a LEFT JOIN LATERAL generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) WITH ORDINALITY s(v,n) ON TRUE",
                    "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,3,0) WITH ORDINALITY s(v,n)",
                    "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(3,1) WITH ORDINALITY s(v,n)",
                ]
                for sql in ordinal_lateral_forms:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and 'input_kind 2' in wire and 'input_lateral 1' in wire and 'input_generator 1' in wire,(sql,wire)
                ancestor_ordinal="SELECT s.v FROM business.items a CROSS JOIN LATERAL (SELECT x.v FROM LATERAL generate_series(1,a.id) WITH ORDINALITY x(v,n)) s"
                ancestor_ordinal_forms=[ancestor_ordinal,
                    "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL (SELECT t.v,t.n FROM LATERAL (SELECT x.v,x.n FROM LATERAL generate_series(1,a.id) WITH ORDINALITY x(v,n)) t) s",
                    "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL (SELECT x.v,x.n FROM business.items b CROSS JOIN LATERAL generate_series(1,COALESCE(a.id,0)+b.id) WITH ORDINALITY x(v,n)) s",
                    "SELECT s.v,s.w,s.n FROM business.items a LEFT JOIN LATERAL (SELECT x.v,x.w,x.n FROM business.items b CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id+b.id),generate_series(10::bigint,a.id::bigint)) WITH ORDINALITY x(v,w,n)) s ON true",
                ]
                for sql in ancestor_ordinal_forms:
                    wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                    assert wire.startswith('LEMO_NATIVE_QUERY ') and '__lemo_native_outer_ref' in wire,(sql,wire)
                # Repeated Bind/Describe consumes the cached normalized Query but
                # never Execute; varying/null controls must not shift capture levels.
                for with_ordinality in [False,True]:
                    for mode in ['force_generic_plan','force_custom_plan']:
                        query('SET plan_cache_mode='+mode);statement=('lateral_series_'+mode+str(int(with_ordinality))).encode()
                        sql='SELECT a.id,s.v'+(',s.n' if with_ordinality else '')+' FROM business.items a CROSS JOIN LATERAL generate_series($1::integer,a.id)'+(' WITH ORDINALITY s(v,n)' if with_ordinality else ' s(v)')
                        client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
                        _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,errors,description)
                        for i,value in enumerate([1,2,None]):
                            portal=statement+str(i).encode();raw=None if value is None else str(value).encode()
                            encoded=struct.pack('!i',-1) if raw is None else struct.pack('!i',len(raw))+raw
                            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                            rows,errors,bound_description,_=client.read_until(b'Z')
                            assert not rows and not errors and bound_description==description,(mode,value,rows,errors,bound_description,description)
                            client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
                        query('DEALLOCATE '+statement.decode())
                query('SET plan_cache_mode=auto')
                query('CREATE ROLE lemo_lateral_reader; GRANT USAGE ON SCHEMA business TO lemo_lateral_reader; GRANT SELECT ON business.items TO lemo_lateral_reader')
                prepared_lateral_acl=[]
                try:
                    query('SET ROLE lemo_lateral_reader')
                    for prepared,sql in [
                        ('lateral_acl','SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v)'),
                        ('lateral_ordinal_acl','SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) WITH ORDINALITY s(v,n)'),
                        ('layered_series_acl','SELECT generate_series(1::bigint,generate_series(1,a.id)::bigint) FROM business.items a'),
                        ('rows_from_acl','SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10::bigint,12)) s(x,y)'),
                        ('rows_from_ordinal_acl','SELECT a.id,s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)'),
                    ]:
                        query('PREPARE '+prepared+' AS '+sql);prepared_lateral_acl.append(prepared)
                    query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) FROM PUBLIC; SET ROLE lemo_lateral_reader')
                    for prepared in prepared_lateral_acl:
                        rows,errors,_,_=client.query('EXECUTE '+prepared)
                        assert not rows and errors and errors[0]['C']=='42501',(prepared,rows,errors)
                    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) TO PUBLIC; REVOKE EXECUTE ON FUNCTION pg_catalog.generate_series(bigint,bigint) FROM PUBLIC; SET ROLE lemo_lateral_reader')
                    for prepared in ['rows_from_acl','rows_from_ordinal_acl','layered_series_acl']:
                        rows,errors,_,_=client.query('EXECUTE '+prepared)
                        assert not rows and errors and errors[0]['C']=='42501',(prepared,rows,errors)
                finally:
                    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer),pg_catalog.generate_series(bigint,bigint) TO PUBLIC')
                    for prepared in prepared_lateral_acl:query('DEALLOCATE '+prepared)
                    query('DROP OWNED BY lemo_lateral_reader; DROP ROLE lemo_lateral_reader')
                extension_evidence=[]
                for name,sql in probes:
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert not rows and errors and errors[0]['C']=='0A000',(name,sql,rows,errors)
                    if name.startswith('sample_'):
                        assert tags == [], (name, tags)
                    if name in ('sample_system_zero','sample_system_full_seed','sample_materialized_cte','sample_custom_handler'):
                        assert description is None, (name, description)
                        assert 'TABLESAMPLE method is not supported on this external relation' in errors[0]['M'],(name,errors)
                    elif name.startswith('sample_'):
                        assert description and struct.unpack_from('!H', description)[0] == 1, (name, description)
                        field_end = description.index(b'\0', 2)
                        assert description[2:field_end] == b'id', (name, description)
                        assert struct.unpack_from('!I', description, field_end + 7)[0] == 23, (name, description)
                        assert 'Sample' in errors[0]['M'],(name,errors)
                    extension_evidence.append({'case':name,'sql':sql,'sqlstate':errors[0]['C'],'reason':errors[0]['M'],'no_rows':True})
                tags = []
                empty_sample = 'SELECT id FROM business.items TABLESAMPLE BERNOULLI (0) WHERE FALSE LIMIT 0'
                rows, errors, description, _ = client.query(empty_sample, command_tags=tags)
                assert not rows and not errors and description and tags == ['SELECT 0'], (rows, errors, description, tags)
                query('DROP FUNCTION public.sample_fake(internal)')
                assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='udf_calls'")==[[None]]
                native_probes=[]
                for sql,wanted in [
                    ("SELECT * FROM generate_series(3,1,-1)",[(3,),(2,),(1,)]),
                    ("SELECT generate_series(1,3,0)",[([],)]),
                    ("SELECT * FROM generate_series(NULL::BIGINT,3)",[]),
                    ("WITH RECURSIVE t(v) AS (VALUES (0) UNION SELECT v FROM t) SELECT * FROM t",[(0,)]),
                ]:
                    actual=db.execute(sql).fetchall();assert actual==wanted,(sql,actual,wanted)
                    native_probes.append({'sql':sql,'rows':actual,'scope':'native DuckDB oracle only; no lemo support claim'})
                try:db.execute('SELECT * FROM generate_series(1,3,0)').fetchall()
                except duckdb.Error as error:native_probes.append({'sql':'SELECT * FROM generate_series(1,3,0)','error':str(error).splitlines()[0]})
                else:raise AssertionError('native table generator accepted zero step')
                (root/'extension-assessment.json').write_text(json.dumps({'extension_rejections':extension_evidence,'integer_series_results':supported,'lateral_series_normal_forms':[{'sql':sql,'derived':derived} for sql,derived in lateral_series_forms],'lateral_cached_describe_modes':['force_generic_plan','force_custom_plan'],'lateral_function_acl_checked':True,'rows_from_ordinal_descriptors':[{'sql':sql,'additional_generators':extra} for sql,extra in rows_from_ordinal_forms],'rows_from_normal_forms':[{'sql':sql,'derived':derived} for sql,derived in rows_from_forms],'rows_from_cached_modes':['force_generic_plan','force_custom_plan'],'rows_from_function_acl_checked':['integer,integer','bigint,bigint'],'scalar_series_descriptors':scalar_series_descriptors,'arithmetic_series_descriptors':arithmetic_series_descriptors,'layered_target_descriptors':[{'sql':sql,'additional_project_sets':layers} for sql,layers in layered_target_forms],'parallel_target_descriptors':[{'sql':sql,'additional_generators':extra,'phase':phase} for sql,extra,phase in parallel_target_forms],'ordinal_lateral_descriptors':ordinal_lateral_forms,'ordinal_lateral_acl_checked':True,'native_probes':native_probes,'udf_results':udf_supported,'udf_rejections':rejected,'volatile_sequence_untouched':True,'workers':[worker_endpoint,peer_endpoint],'status':'bounded integer FROM/ordinality execution verified; other admission gaps retained'},indent=2)+'\n')
                print('PASS recursive CTE/SRF/UDF assessment: '+str(len(extension_evidence)+len(rejected))+' rejected shapes, '+str(len(supported))+' integer-series results, no volatile side effect',flush=True)
            print('PASS immutable inlineable SQL UDF execution, cached replacement/ACL, no volatile side effect',flush=True)
            return
        if args.case=='boolean-aggregate':
            boolean_queries=[
                'SELECT BOOL_AND(active),BOOL_OR(active),EVERY(active),COUNT(active) FROM business.items',
                'SELECT BOOL_AND(active),BOOL_OR(active),EVERY(active) FROM business.items WHERE active IS NULL',
                'SELECT BOOL_AND(active),BOOL_OR(active),EVERY(active) FROM business.items WHERE id<0',
                'SELECT active,BOOL_AND(active),BOOL_OR(active),COUNT(*) FROM business.items GROUP BY active ORDER BY active NULLS LAST',
                'SELECT BOOL_AND(DISTINCT active),BOOL_OR(DISTINCT active),EVERY(DISTINCT active) FROM business.items',
                'SELECT BOOL_AND(active) FILTER(WHERE id>0),BOOL_OR(active) FILTER(WHERE id<0),EVERY(active) FILTER(WHERE id=7) FROM business.items',
                'SELECT active,BOOL_AND(active),BOOL_OR(active),GROUPING(active) FROM business.items GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS LAST',
                'SELECT a.active,BOOL_AND(b.active),BOOL_OR(b.active),COUNT(*) FROM business.items a JOIN business.items b ON a.label=b.label GROUP BY a.active HAVING BOOL_OR(b.active) ORDER BY a.active NULLS LAST',
                'SELECT id,BOOL_AND(active) OVER(),BOOL_OR(active) OVER(PARTITION BY label) FROM business.items ORDER BY id',
                'SELECT id,BOOL_OR(active) FILTER(WHERE id>0) OVER() FROM business.items ORDER BY id',
                'SELECT id,BOOL_AND(active) OVER w,BOOL_OR(active) OVER w,ROW_NUMBER() OVER w FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,EVERY(active) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING),BOOL_OR(active) OVER(ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id',
                'SELECT id,BOOL_AND(active) OVER(ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM business.items WHERE active IS NULL ORDER BY id',
            ]
            def boolean_value(value):
                return None if value is None else ('t' if value else 'f') if isinstance(value,bool) else str(value)
            for sql in boolean_queries:
                expected=[[boolean_value(v) for v in row] for row in db.execute(sql.replace('EVERY(', 'BOOL_AND(').replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            rows,errors,desc,_=client.query('SELECT BOOL_AND(active),BOOL_OR(active),EVERY(active) FROM business.items')
            assert not errors and desc,(errors,desc)
            offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[16,16,16],types
            failed('SELECT BOOL_AND(id) FROM business.items','42883')
            # Argument evaluation follows the fixed DuckDB kernel, including
            # errors in rows excluded by the aggregate FILTER.
            assert query('SELECT BOOL_AND(CAST(id AS SMALLINT)>0) FILTER(WHERE id>0) FROM business.items')==[['t']]
            native_baseline('SELECT BOOL_OR(ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END)>0) FILTER(WHERE id<22) FROM business.items')
            rows,errors,_,_=client.query('SELECT BOOL_OR(ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END)>0) FROM business.items')
            assert errors and not rows,(rows,errors)
            (root/'boolean-aggregate-acceptance.json').write_text(json.dumps({'queries':boolean_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'describe_oids':types},indent=2)+'\n')
            print('PASS boolean aggregates, NULL/empty/DISTINCT/FILTER/ROLLUP/Join and mixed moving windows',flush=True)
            return
        if args.case in ('aggregate-distinct','aggregate-filter'):
            codec_lineage_sql='SELECT active,SUM(DISTINCT id) AS s,AVG(DISTINCT id) AS a,COUNT(DISTINCT label) AS l,COUNT(DISTINCT LENGTH(label)) AS n FROM business.items GROUP BY active ORDER BY active NULLS LAST'
            distinct_queries=[
                'SELECT COUNT(DISTINCT LENGTH(label)) AS n FROM business.items',
                'SELECT COUNT(DISTINCT LENGTH(label)) AS n,COUNT(DISTINCT label) AS c FROM business.items',
                'SELECT SUM(DISTINCT LENGTH(label)) AS s,AVG(DISTINCT LENGTH(label)) AS a,MIN(DISTINCT label) AS lo,MAX(DISTINCT label) AS hi,COUNT(DISTINCT label) AS c,COUNT(*) AS n,SUM(LENGTH(label)) AS total FROM business.items',
                codec_lineage_sql,
                'SELECT SUM(DISTINCT price) AS s,AVG(DISTINCT price) AS a,MIN(DISTINCT wide) AS lo,MAX(DISTINCT fraction) AS hi FROM business.money',
                'SELECT SUM(DISTINCT id) AS s,AVG(DISTINCT id) AS a,MIN(DISTINCT label) AS lo,COUNT(DISTINCT label) AS c FROM business.items WHERE id<0',
                'SELECT SUM(DISTINCT label) FROM business.items',
            ]
            # The invalid SUM text signature is rejected by PG before export.
            rows,errors,_,_=client.query(distinct_queries.pop());assert errors,(rows,errors)
            distinct_queries.extend([
                'SELECT SUM(DISTINCT LENGTH(label)) AS s,AVG(DISTINCT LENGTH(label)) AS a,COUNT(DISTINCT label) AS c FROM business.items WHERE label IS NULL',
                'SELECT a.active,SUM(DISTINCT b.id) AS s,AVG(DISTINCT LENGTH(b.label)) AS a,COUNT(*) AS n FROM business.items a JOIN business.items b ON a.label=b.label GROUP BY a.active HAVING SUM(DISTINCT b.id)>0 ORDER BY a.active NULLS LAST',
                'SELECT active,SUM(DISTINCT LENGTH(label)) AS s,COUNT(DISTINCT label) AS n,GROUPING(active) AS g FROM business.items GROUP BY ROLLUP(active) ORDER BY g,active NULLS LAST',
            ])
            if args.case=='aggregate-filter':
                distinct_queries.insert(0,
                    'SELECT active,COUNT(DISTINCT id) AS n,'
                    'COUNT(DISTINCT id) FILTER(WHERE id<5) AS low_count,'
                    'COUNT(DISTINCT id) FILTER(WHERE id BETWEEN 3 AND 9) AS middle_count,'
                    'COUNT(DISTINCT id) FILTER(WHERE id<0) AS empty_count '
                    'FROM business.items GROUP BY active ORDER BY active NULLS LAST')
                distinct_queries.extend([
                    'SELECT COUNT(*) FILTER(WHERE active) AS t,COUNT(*) FILTER(WHERE NOT active) AS f,COUNT(*) FILTER(WHERE active IS NULL) AS z,SUM(id) FILTER(WHERE id<10) AS a,SUM(id) FILTER(WHERE id>10) AS b,SUM(id) AS total FROM business.items',
                    'SELECT active,COUNT(*) FILTER(WHERE id<0) AS n,SUM(id) FILTER(WHERE id<0) AS s,AVG(id) FILTER(WHERE NULL) AS a FROM business.items GROUP BY active ORDER BY active NULLS LAST',
                    'SELECT COUNT(label) FILTER(WHERE active) AS n,COUNT(DISTINCT label) FILTER(WHERE NOT active) AS d,SUM(DISTINCT LENGTH(label)) FILTER(WHERE active) AS s,AVG(DISTINCT LENGTH(label)) FILTER(WHERE NOT active) AS a FROM business.items',
                    'SELECT SUM(price) FILTER(WHERE id=1) AS s,AVG(DISTINCT price) FILTER(WHERE id>1) AS a,MIN(price) FILTER(WHERE id>1) AS lo,MAX(price) FILTER(WHERE id<0) AS hi FROM business.money',
                    'SELECT active,COUNT(*) FILTER(WHERE active) AS n,SUM(id) FILTER(WHERE active) AS s,GROUPING(active) AS g FROM business.items GROUP BY ROLLUP(active) HAVING COUNT(*) FILTER(WHERE active)>=0 ORDER BY g,active NULLS LAST',
                    'SELECT COUNT(*) FILTER(WHERE active) AS n,SUM(id) FILTER(WHERE active) AS s FROM business.items WHERE id<0',
                    'SELECT STDDEV_SAMP(id) FILTER(WHERE id<3) AS s,STDDEV_SAMP(id) FILTER(WHERE id=1) AS single FROM business.items',
                ])
                native_baseline('SELECT SUM(ABS(CASE WHEN id=0 THEN (-2147483648)::INTEGER ELSE id END)) FILTER(WHERE id>0) AS s FROM business.items')
                native_baseline('SELECT COUNT(SUBSTRING(label,1,-id)) FILTER(WHERE id>0) AS n FROM business.items')
                assert query('SELECT COUNT(SUBSTRING(label,1,-id)) FILTER(WHERE id<0) AS n FROM business.items')==[['0']]
            for sql in distinct_queries:
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values')).fetchall()
                actual=query(sql);assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            if args.case=='aggregate-filter':
                sql=codec_lineage_sql
                saved=root/'codec-lineage-query.bound'
                saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()
                for reuse in ['on','off']:
                    job=root/('codec-lineage-'+reuse)
                    output=execute_native(job,['--native-query',saved,'--partitions','3',
                        '--reuse-hash-partitioning',reuse])
                    result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                    actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                    assert actual==expected,(reuse,actual,expected)
            assert len(query('SELECT STDDEV_SAMP(DISTINCT id) FROM business.items'))==1
            (root/(args.case+'-acceptance.json')).write_text(json.dumps({'queries':distinct_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'null_empty_duplicates':True},indent=2)+'\n')
            print('PASS '+args.case+' complete groups, mixed domains, NULL/empty/error guards, Join/HAVING/ROLLUP',flush=True)
            return
        if args.case=='text-functions':
            source="(SELECT id,CASE id WHEN 1 THEN ' Aaé你好 ' WHEN 2 THEN ' x ' WHEN 3 THEN '' WHEN 4 THEN '😀é' WHEN 6 THEN 'xxabxx' ELSE label END AS s FROM business.items) t"
            text_queries=[
                "SELECT id,UPPER(s) AS u,LENGTH(s) AS n,CHAR_LENGTH(s) AS c,OCTET_LENGTH(s) AS b,REVERSE(s) AS r FROM "+source+" ORDER BY id",
                "SELECT id,BTRIM(s) AS b,LTRIM(s) AS l,RTRIM(s) AS r,BTRIM(s,'xé') AS c,REPLACE(s,'a','你好') AS p,STRPOS(s,'好') AS n FROM "+source+" ORDER BY id",
                "SELECT id,LEFT(s,-1) AS l,RIGHT(s,-1) AS r,LEFT(s,0) AS z,RIGHT(s,20) AS w FROM "+source+" ORDER BY id",
                "SELECT UPPER(label) AS k,COUNT(*) AS n,COUNT(DISTINCT LENGTH(label)) AS d,SUM(LENGTH(label)) AS s FROM business.items GROUP BY UPPER(label) ORDER BY k NULLS LAST",
                "SELECT DISTINCT REVERSE(label) AS k FROM business.items ORDER BY k NULLS LAST LIMIT 5",
                "SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON UPPER(a.label)=UPPER(b.label) WHERE STRPOS(a.label,'好')>0 ORDER BY a.id,b.id LIMIT 12",
            ]
            for sql in text_queries:
                oracle_sql=sql.replace('BTRIM(', 'trim(').replace('OCTET_LENGTH(', 'strlen(').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if value is None else str(value) for value in row] for row in db.execute(oracle_sql).fetchall()]
                assert query(sql)==expected,(sql,query(sql),expected)
            rows,errors,desc,_=client.query("SELECT LENGTH(label) AS n,STRPOS(label,'好') AS p FROM business.items LIMIT 1")
            assert not errors,(errors,desc)
            offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[23,23],types
            (root/'text-functions-acceptance.json').write_text(json.dumps({'queries':text_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'null_unicode_duplicate_bags':True},ensure_ascii=False,indent=2)+'\n')
            print('PASS text functions, GROUP/count distinct/SUM, Sort/Limit and Join combinations',flush=True)
            return
        if args.case in ('decimal-comparison',):
            for expression in ('price - price', 'CAST(price - price AS DECIMAL(38,0))'):
                sql=f'SELECT {expression} FROM business.money WHERE id=1'
                expected=db.execute(sql.replace('business.money','money')).fetchone()[0]
                assert query(sql)==[[str(expected)]],sql
            print('PASS native decimal subtraction and explicit cast',flush=True)
            decimal_queries=[
                'SELECT id,CAST(price AS DECIMAL(38,2))>0.9*CAST(price AS DECIMAL(38,2)) AS compared FROM business.money ORDER BY id',
                'SELECT id,CAST(price AS DECIMAL(38,2))=CAST(price AS DECIMAL(38,3)) AS compared FROM business.money ORDER BY id',
                'SELECT id,CAST(price AS DECIMAL(38,2))<CAST(12.341 AS DECIMAL(38,3)) AS compared FROM business.money ORDER BY id',
                'SELECT sum(price) BETWEEN 0.9*sum(price) AND 1.1*sum(price) AS compared FROM business.money',
                'SELECT sum(price) BETWEEN 0.9*sum(price) AND 1.1*sum(price) AS compared FROM business.money WHERE id<0',
            ]
            for sql in decimal_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.date_values','date_values')).fetchall();actual=query(sql)
                wanted=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in expected]
                assert actual==wanted,(sql,actual,wanted)
            rows,errors,_,_=client.query('SELECT wide>CAST(price AS DECIMAL(38,2)) AS compared FROM business.money WHERE id=1')
            assert not rows and errors and ('out of range' in errors[0]['M'].lower() or 'could not cast' in errors[0]['M'].lower()),(rows,errors)
            path=ROOT/'scripts/tpcds/queries/q58.sql';assert hashlib.sha256(path.read_bytes()).hexdigest()==pin['query_sha256'][path.name]
            expected=db.execute(path.read_text()).fetchall();actual=query(path.read_text())
            assert len(expected)==1 and len(actual)==1 and actual[0][0]=='comparison' and all(Decimal(v)==100 for v in actual[0][1:]),(actual,expected)
            print('PASS DECIMAL comparison: common width/scale, exact thresholds, NULL, checked overflow, original nonempty Q58',root)
            return

        if args.case in ('mark-subquery',):
            mark_queries=[
                'SELECT a.id,a.price IN (SELECT b.price FROM business.money b) AS matched FROM business.money a ORDER BY a.id',
                'SELECT a.id,a.price NOT IN (SELECT b.price FROM business.money b) AS matched FROM business.money a ORDER BY a.id',
                'SELECT a.id,a.price IN (SELECT b.price FROM business.money b WHERE b.id<0) AS matched FROM business.money a ORDER BY a.id',
                'SELECT a.id,a.price NOT IN (SELECT b.price FROM business.money b WHERE b.id<0) AS matched FROM business.money a ORDER BY a.id',
                'SELECT a.id,a.id IN (SELECT b.id FROM business.money b UNION ALL SELECT b.id FROM business.money b) AS matched FROM business.money a ORDER BY a.id',
                'SELECT a.id FROM business.money a WHERE a.id=3 OR a.id IN (SELECT b.id FROM business.money b WHERE b.id=1) ORDER BY a.id',
                'SELECT a.id FROM business.money a WHERE a.price NOT IN (SELECT b.price FROM business.money b) ORDER BY a.id',
                'SELECT a.id,a.price IN (SELECT b.price FROM business.money b WHERE b.id=1) AS matched FROM business.money a ORDER BY a.id',
                'SELECT a.id,a.price IN (SELECT b.price FROM business.money b ORDER BY b.id LIMIT 1) AS matched FROM business.money a ORDER BY a.id',
            ]
            for sql in mark_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.date_values','date_values')).fetchall();actual=query(sql)
                expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in expected]
                assert actual==expected,(sql,actual,expected)
            path=ROOT/'scripts/tpcds/queries/q45.sql';assert hashlib.sha256(path.read_bytes()).hexdigest()==pin['query_sha256'][path.name]
            expected=db.execute(path.read_text()).fetchall();actual=query(path.read_text())
            wanted=[[str(v) if not isinstance(v,Decimal) else format(v,'f') for v in row] for row in expected]
            assert actual==wanted and len(actual)==2 and [Decimal(row[-1]) for row in actual]==[Decimal('10'),Decimal('20')],(actual,wanted)
            print('PASS IN/NOT IN mark: true/false/unknown, empty RHS, NULL LHS/RHS, duplicates, OR, LIMIT',root)
            return


        if args.case in ('scalar-subquery',):
            scalar_queries=[
                'SELECT id,(SELECT price FROM business.money WHERE id=1) AS value FROM business.money ORDER BY id',
                'SELECT id,(SELECT price FROM business.money WHERE id=3) AS value FROM business.money ORDER BY id',
                'SELECT id,(SELECT price FROM business.money WHERE id<0) AS value FROM business.money ORDER BY id',
                'SELECT id FROM business.money WHERE price>(SELECT avg(price) FROM business.money) ORDER BY id',
                'SELECT count(*) AS n FROM business.money HAVING count(*)>(SELECT count(*) FROM business.money WHERE id<0)',
                'SELECT sum(id)+(SELECT count(*) FROM business.money) AS value FROM business.money',
                'SELECT sum(id)+(SELECT count(*) FROM business.money) AS value FROM business.money WHERE id<0',
                'SELECT id FROM business.money WHERE id BETWEEN (SELECT min(id) FROM business.money) AND (SELECT max(id) FROM business.money) ORDER BY id',
                'SELECT id,(SELECT avg(price) FROM business.money) AS value FROM business.money ORDER BY id',
                'SELECT id FROM business.money WHERE id=(SELECT id FROM business.money ORDER BY id DESC LIMIT 1) ORDER BY id',
                'SELECT id FROM business.money WHERE id=(SELECT max(id) FROM business.money WHERE price>(SELECT avg(price) FROM business.money)) ORDER BY id',
            ]
            for sql in scalar_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.date_values','date_values')).fetchall();numeric=[str(d[1]) not in ('VARCHAR','DATE') for d in db.description];actual=query(sql)
                expected=[tuple(None if v is None else Decimal(str(v)) if numeric[i] else str(v) for i,v in enumerate(row)) for row in expected]
                observed=[tuple(None if v is None else Decimal(v) if numeric[i] else v for i,v in enumerate(row)) for row in actual]
                assert observed==expected,(sql,actual,expected)
            for sql in [
                'SELECT id,(SELECT price FROM business.money) AS value FROM business.money',
                'SELECT id FROM business.money WHERE id<(SELECT id FROM business.money)',
                'SELECT id,(SELECT price FROM business.money) AS value FROM business.money WHERE id<0',
            ]:
                rows,errors,_,_=client.query(sql);assert not rows and errors and 'more than one row' in errors[0]['M'],(sql,rows,errors)
            print('PASS scalar subqueries: zero/NULL/one/many, COUNT empty, HAVING, nesting, LIMIT, two workers',root)
            return

        if args.case in ('grouping-sets',):
            grouping_queries=[
                'SELECT price,count(*),sum(id),grouping(price) FROM business.money GROUP BY ROLLUP(price)',
                'SELECT price,count(*),grouping(price) FROM business.money WHERE id<0 GROUP BY ROLLUP(price)',
                'SELECT price,count(*),grouping(price) FROM business.money GROUP BY GROUPING SETS ((price),(price),(),())',
                'SELECT id,price,count(*),grouping(id,price) AS gid,grouping(price,id) AS reverse_gid FROM business.money GROUP BY CUBE(id,price)',
                'SELECT id,price,sum(id),grouping(id,price) FROM business.money GROUP BY ROLLUP(id,price) HAVING grouping(id,price)>0 OR sum(id)>1',
                'SELECT price,avg(id) AS mean_id,avg(price) AS mean_price,count(DISTINCT id) FROM business.money GROUP BY ROLLUP(price)',
                'SELECT price,grouping(price),rank() OVER (ORDER BY sum(id)) FROM business.money GROUP BY ROLLUP(price)',
                'SELECT count(*) FROM business.money WHERE id<0 GROUP BY GROUPING SETS ((),())',
                'SELECT price,count(*) FROM (SELECT price FROM business.money UNION ALL SELECT price FROM business.money) s GROUP BY ROLLUP(price)',
            ]
            for sql in grouping_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.date_values','date_values')).fetchall();actual=query(sql)
                numeric=[str(d[1])!='VARCHAR' and str(d[1])!='DATE' for d in db.description]
                expected=[tuple(None if v is None else Decimal(str(v)) if numeric[i] else str(v) for i,v in enumerate(row)) for row in expected]
                observed=[tuple(None if v is None else Decimal(v) if numeric[i] else v for i,v in enumerate(row)) for row in actual]
                assert Counter(observed)==Counter(expected),(sql,actual,expected)
            print('PASS grouping sets: NULL vs subtotal, duplicates, empty totals, bit order, HAVING, AVG, window, multiple workers',root)
            return

        if args.case=='float32':
            floating_join=(
                'SELECT a.id AS a,b.id AS b FROM business.real_numbers a '
                'JOIN business.real_numbers b ON a.value=b.value '
                'WHERE a.id IN (3,6,10) AND b.id IN (4,6,10)'
            )
            actual=query(floating_join)
            assert Counter(map(tuple,actual))==Counter({('3','4'):1,('10','10'):1}),(floating_join,actual)
            bound=root/'float32-shuffle-join.bound'
            bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(floating_join)+')')[0][0])
            described=explain_native(['--native-query',bound,'--shared-table','real_numbers='+str(real_file),
                                      '--partitions','3','--join-strategy','auto'])
            exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
            hash_exchanges=sum(row[row.index('kind')+1]=='0' for row in exchanges)
            assert hash_exchanges==2,described
            floating_join_plan=root/'float32-shuffle-join.txt'
            floating_join_plan.write_text(described)
            real_queries=[
                'SELECT id,value,CAST(value AS DOUBLE PRECISION) AS widened FROM business.real_numbers ORDER BY id',
                'SELECT MIN(value) AS lo,MAX(value) AS hi,SUM(value) AS s,AVG(value) AS a,COUNT(DISTINCT value) AS n FROM business.real_numbers WHERE id<9',
                'SELECT CASE WHEN value=0 THEN CAST(0 AS REAL) ELSE value END AS k,COUNT(*) AS n FROM business.real_numbers GROUP BY CASE WHEN value=0 THEN CAST(0 AS REAL) ELSE value END ORDER BY k NULLS LAST',
                'SELECT DISTINCT CASE WHEN value=0 THEN CAST(0 AS REAL) ELSE value END AS k FROM business.real_numbers ORDER BY k NULLS LAST',
                'SELECT a.id AS a,b.value AS b FROM business.real_numbers a JOIN business.floating b ON a.value=b.value ORDER BY a.id',
                'SELECT id,COALESCE(value,CAST(0 AS REAL)) AS c,CASE WHEN id<9 THEN value ELSE CAST(0 AS REAL) END AS k FROM business.real_numbers ORDER BY id',
                'SELECT id,value+CAST(1 AS REAL) AS plus,value*CAST(2 AS REAL) AS twice FROM business.real_numbers WHERE id<9 ORDER BY id',
                'SELECT id,MIN(value) OVER w AS lo,MAX(value) OVER w AS hi,SUM(value) OVER w AS s,ROW_NUMBER() OVER w AS rn FROM business.real_numbers WHERE id<6 WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,FLOOR(value) AS f,CEIL(value) AS c,TRUNC(value) AS t,SIGN(value) AS s,ROUND(value) AS r FROM business.real_numbers WHERE id<9 ORDER BY id',
                'SELECT value FROM business.real_numbers WHERE id IN (0,1,2,6) UNION ALL SELECT CAST(value AS REAL) FROM business.floating ORDER BY value NULLS FIRST',
            ]
            for sql in real_queries:
                oracle=sql.replace('business.real_numbers','real_numbers').replace('business.floating','floating').replace('ROUND(value)','round_even(CAST(value AS DOUBLE),0)')
                cursor=db.execute(oracle);types=[str(column[1]) for column in cursor.description];expected=cursor.fetchall();actual=query(sql)
                assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference,typ in zip(observed,wanted,types):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,float):
                            parsed=float(value)
                            if math.isnan(reference):assert math.isnan(parsed),(sql,value,reference)
                            elif typ=='FLOAT':assert struct.pack('!f',parsed)==struct.pack('!f',reference),(sql,value,reference)
                            else:assert parsed==reference,(sql,value,reference)
                        else:assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
            for sql in ['SELECT CAST(CASE WHEN id=0 THEN CAST(1e100 AS DOUBLE PRECISION) ELSE CAST(id AS DOUBLE PRECISION) END AS REAL) FROM business.real_numbers']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(rows,errors)
            rows,errors,desc,_=client.query('SELECT value AS v,MIN(value) OVER () AS lo,MAX(value) OVER () AS hi,SUM(value) OVER () AS s,AVG(value) OVER () AS a FROM business.real_numbers WHERE id<6 LIMIT 1');assert not errors,errors
            offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[700,700,700,701,701],types
            query('ALTER FOREIGN TABLE business.real_numbers ALTER COLUMN value TYPE DOUBLE PRECISION');failed('SELECT value FROM business.real_numbers','0A000');query('ALTER FOREIGN TABLE business.real_numbers ALTER COLUMN value TYPE REAL')
            sql=b'SELECT CAST($1 AS REAL) AS value,CAST($1 AS DOUBLE PRECISION) AS widened FROM business.real_numbers WHERE id=0'
            client.socket.sendall(packet(b'P',b'real_binary\0'+sql+b'\0'+struct.pack('!HI',1,700))+packet(b'S'));_,errors,_,_=client.read_until(b'Z');assert not errors,errors
            binary_values=[0.1,-0.0,struct.unpack('!f',bytes.fromhex('00000001'))[0],struct.unpack('!f',bytes.fromhex('7f7fffff'))[0],float('nan'),float('inf'),None]
            for index,value in enumerate(binary_values):
                portal=('real_binary_'+str(index)).encode();raw=None if value is None else struct.pack('!f',value)
                bind=portal+b'\0real_binary\0'+struct.pack('!HHH',1,1,1)+struct.pack('!i',-1 if raw is None else 4)+(raw or b'')+struct.pack('!HH',1,1)
                client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                observed=[];description=None
                while True:
                    kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4);assert kind!=b'E',data
                    if kind==b'T':description=data
                    if kind==b'D':
                        assert struct.unpack_from('!H',data)[0]==2;at=2;fields=[]
                        for width,fmt in [(4,'!f'),(8,'!d')]:
                            length=struct.unpack_from('!i',data,at)[0];at+=4;assert length in (-1,width),data
                            fields.append(None if length<0 else data[at:at+length]);at+=max(length,0)
                        observed.append(fields)
                    if kind==b'Z':break
                assert len(observed)==1 and description is not None,(observed,description)
                if raw is None:assert observed==[[None,None]],observed
                else:
                    rounded=struct.unpack('!f',raw)[0]
                    if math.isnan(rounded):assert math.isnan(struct.unpack('!f',observed[0][0])[0]) and math.isnan(struct.unpack('!d',observed[0][1])[0]),observed
                    else:assert observed[0]==[raw,struct.pack('!d',rounded)],observed
            bind=b'real_overflow\0real_binary\0'+struct.pack('!HH',0,1)+struct.pack('!i',5)+b'1e100'+struct.pack('!H',0)
            client.socket.sendall(packet(b'B',bind)+packet(b'E',b'real_overflow\0'+struct.pack('!I',0))+packet(b'S'));rows,errors,_,_=client.read_until(b'Z');assert not rows and errors and errors[0]['C']=='22003',(rows,errors)
            (root/'float32-acceptance.json').write_text(json.dumps({
                'queries':[floating_join,*real_queries],
                'shuffle_join':{'hash_exchanges':hash_exchanges,'plan':str(floating_join_plan)},
                'binary_cases':len(binary_values),'workers':[worker_endpoint,peer_endpoint],'partitions':3,
            },indent=2)+'\n')
            print('PASS FLOAT32 exact source/binary transport and widening, typed aggregates/joins/windows, NULL/nonfinite/subnormal and overflow',flush=True)
            return
        if args.case=='smallint':
            small_queries=[
                'SELECT id,value,CAST(value AS INTEGER) AS i,CAST(value AS BIGINT) AS b,CAST(value AS NUMERIC) AS d FROM business.small_numbers ORDER BY id',
                'SELECT MIN(value) AS lo,MAX(value) AS hi,SUM(value) AS s,AVG(value) AS a,COUNT(DISTINCT value) AS n FROM business.small_numbers',
                'SELECT value,COUNT(*) AS n,SUM(value) AS s FROM business.small_numbers GROUP BY value ORDER BY value NULLS FIRST',
                'SELECT DISTINCT value FROM business.small_numbers ORDER BY value NULLS LAST LIMIT 7',
                'SELECT value FROM business.small_numbers UNION ALL SELECT CAST(id AS INTEGER) AS value FROM business.items ORDER BY value NULLS FIRST',
                'SELECT value FROM business.small_numbers INTERSECT SELECT value FROM business.small_numbers',
                'SELECT a.id AS a,b.id AS b FROM business.small_numbers a JOIN business.items b ON a.value=b.id ORDER BY a.id,b.id',
                'SELECT id,COALESCE(value,CAST(0 AS SMALLINT)) AS c,CASE WHEN id<4 THEN value ELSE CAST(0 AS SMALLINT) END AS k FROM business.small_numbers ORDER BY id',
                'SELECT id,MOD(value,CAST(-1 AS SMALLINT)) AS m,SIGN(value) AS s FROM business.small_numbers ORDER BY id',
                'SELECT id,MIN(value) OVER w AS lo,MAX(value) OVER w AS hi,COUNT(value) OVER w AS n,ROW_NUMBER() OVER w AS rn FROM business.small_numbers WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,value+CAST(1 AS SMALLINT) AS added FROM business.small_numbers WHERE id<>1 AND id<>8 ORDER BY id',
                'SELECT id,value+1 AS wide_added FROM business.small_numbers ORDER BY id',
                'SELECT id,MIN(value) OVER w AS lo,RANK() OVER w AS r FROM business.small_numbers WHERE value=1 WINDOW w AS (ORDER BY value) ORDER BY id',
                'SELECT value,COUNT(*) AS n,GROUPING(value) AS g FROM business.small_numbers GROUP BY ROLLUP(value) ORDER BY g,value NULLS FIRST',
            ]
            for sql in small_queries:
                oracle=sql.replace('business.small_numbers','small_numbers').replace('business.items',"read_parquet("+literal(typed)+")")
                if 'AS wide_added' in sql:oracle=oracle.replace('value+1','value+CAST(1 AS INTEGER)')
                oracle=oracle.replace('MOD(value,CAST(-1 AS SMALLINT))','CASE WHEN value IS NULL THEN NULL ELSE CAST(0 AS SMALLINT) END')
                expected=db.execute(oracle).fetchall();actual=query(sql)
                assert len(actual)==len(expected),(sql,actual,expected)
                # INTERSECT order is unspecified; compare its exact bag.
                normal=lambda rows:[tuple(None if v is None else Decimal(str(v)) for v in row) for row in rows]
                if 'INTERSECT' in sql:assert Counter(normal(actual))==Counter(normal(expected)),(sql,actual,expected)
                else:assert normal(actual)==normal(expected),(sql,actual,expected)
            assert query('SELECT SUM(ABS(value)) FILTER(WHERE value<>-32768) AS total FROM business.small_numbers')==[['65539']]
            for sql in ['SELECT CAST(id+32768 AS SMALLINT) FROM business.items','SELECT ABS(value) FROM business.small_numbers','SELECT value+CAST(1 AS SMALLINT) FROM business.small_numbers']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            rows,errors,desc,_=client.query('SELECT value AS s,MIN(value) OVER () AS lo,MAX(value) OVER () AS hi FROM business.small_numbers LIMIT 1');assert not errors,errors
            offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[21,21,21],types
            query('ALTER FOREIGN TABLE business.small_numbers ALTER COLUMN value TYPE INTEGER')
            failed('SELECT value FROM business.small_numbers','0A000')
            query('ALTER FOREIGN TABLE business.small_numbers ALTER COLUMN value TYPE SMALLINT')
            # Both parameter input and result output use native PG int2 binary.
            sql=b'SELECT CAST($1 AS SMALLINT) AS value FROM business.small_numbers WHERE id=0'
            client.socket.sendall(packet(b'P',b'small_binary\0'+sql+b'\0'+struct.pack('!HI',1,21))+packet(b'S'));_,errors,_,_=client.read_until(b'Z');assert not errors,errors
            for index,value in enumerate([-32768,32767,None]):
                portal=('small_binary_'+str(index)).encode();raw=None if value is None else struct.pack('!h',value)
                bind=portal+b'\0small_binary\0'+struct.pack('!HHH',1,1,1)+struct.pack('!i',-1 if raw is None else 2)+(raw or b'')+struct.pack('!HH',1,1)
                client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                observed=[];description=None
                while True:
                    kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                    assert kind!=b'E',data
                    if kind==b'T':description=data
                    if kind==b'D':
                        assert struct.unpack_from('!H',data)[0]==1;length=struct.unpack_from('!i',data,2)[0]
                        assert length in (-1,2),data;observed.append(None if length<0 else struct.unpack_from('!h',data,6)[0])
                    if kind==b'Z':break
                assert observed==[value] and description is not None,(observed,description)
                at=description.index(b'\0',2)+1;assert struct.unpack_from('!I',description,at+6)[0]==21 and struct.unpack_from('!H',description,at+16)[0]==1,description
            bind=b'small_overflow\0small_binary\0'+struct.pack('!HH',0,1)+struct.pack('!i',5)+b'32768'+struct.pack('!H',0)
            client.socket.sendall(packet(b'B',bind)+packet(b'E',b'small_overflow\0'+struct.pack('!I',0))+packet(b'S'))
            rows,errors,_,_=client.read_until(b'Z');assert not rows and errors and errors[0]['C']=='22003',(rows,errors)
            (root/'smallint-acceptance.json').write_text(json.dumps({'queries':small_queries,'binary_values':[-32768,32767,None],'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS SMALLINT exact source, type promotion, aggregates/joins/windows, overflow and binary PG Portal parameters/results',flush=True)
            return
        if args.case=='numeric-functions':
            math_queries=[
                'SELECT id,floor(price) AS f,ceil(price) AS c,ceiling(price) AS ce,trunc(price) AS t,trunc(price,1) AS p,trunc(price,-1) AS n,sign(price) AS s,mod(price,0.5) AS m FROM business.money ORDER BY id',
                'SELECT id,floor(wide) AS f,ceil(wide) AS c,trunc(wide,-1) AS t,sign(wide) AS s,mod(wide,CAST(2 AS DECIMAL(38,0))) AS m FROM business.money ORDER BY id',
                'SELECT id,sign(fraction) AS s,floor(fraction) AS f,ceil(fraction) AS c,trunc(fraction,37) AS t FROM business.money ORDER BY id',
                'SELECT value,floor(value) AS f,ceil(value) AS c,trunc(value) AS t,sign(value) AS s FROM business.floating ORDER BY value NULLS FIRST',
                'SELECT id,mod(id,3) AS m,id%3 AS op,mod(amount,CAST(-3 AS BIGINT)) AS b FROM business.items ORDER BY id',
                'SELECT mod(id,3) AS k,count(*) AS n,count(DISTINCT floor(id/2)) AS d,sum(ceil(id/2)) AS s FROM business.items GROUP BY mod(id,3) ORDER BY k',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON mod(a.id,3)=mod(b.id,3) ORDER BY a.id,b.id LIMIT 10',
                'SELECT id,trunc(price,NULL::INTEGER) AS n,trunc(price,(-2147483648)::INTEGER) AS tiny,trunc(price,2147483647) AS huge FROM business.money ORDER BY id',
                'SELECT sum(mod(id,0)) FILTER(WHERE id<0) AS s FROM business.items',
                'SELECT id,mod(CASE WHEN id=0 THEN NULL ELSE id END,0) AS n FROM business.items WHERE id=0',
                'SELECT id,sum(floor(price)) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM business.money ORDER BY id',
            ]
            for sql in math_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")").replace('business.floating','floating')).fetchall();actual=query(sql)
                assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            minimum='SELECT MOD(CASE WHEN id=0 THEN (-9223372036854775808)::BIGINT ELSE CAST(id AS BIGINT) END,-1) AS m FROM business.items'
            assert query(minimum)==[['0'] for _ in range(23)]
            zero_errors=[]
            for offending in (0,22):
                rows,errors,_,_=client.query('SELECT mod(id,CASE WHEN id='+str(offending)+' THEN 0 ELSE 1 END) AS m FROM business.items')
                assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
                zero_errors.append({'offending_id':offending,'rows':len(rows),'sqlstate':errors[0]['C']})
            rows,errors,desc,_=client.query('SELECT floor(price) AS f,trunc(price,1) AS t,sign(price) AS s FROM business.money LIMIT 1')
            assert not errors,errors
            offset=2;fields=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;fields.append((struct.unpack_from('!I',desc,offset+6)[0],struct.unpack_from('!i',desc,offset+12)[0]));offset+=18
            assert fields==[(1700,(18<<16)+4),(1700,(18<<16)+1+4),(1700,(18<<16)+4)],fields
            rows,errors,desc,_=client.query('SELECT mod(id,3) AS i,mod(amount,3::BIGINT) AS b FROM business.items LIMIT 1')
            assert not errors,errors
            offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[23,20],types
            failed('SELECT TRUNC(price,CAST(id AS INTEGER)) FROM business.money','0A000')
            failed('PREPARE variable_decimal_trunc(integer) AS SELECT TRUNC(price,$1) FROM business.money','0A000')
            (root/'numeric-functions-acceptance.json').write_text(json.dumps({'queries':math_queries,'min_integer_query':minimum,'zero_errors':zero_errors,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS numeric functions, DECIMAL extremes/Describe, NULL/errors, GROUP/DISTINCT/SUM/Join/window combinations',flush=True)
            return
        if args.case=='rows-frame':
            frames=['1 PRECEDING AND CURRENT ROW','2 PRECEDING AND 1 FOLLOWING','CURRENT ROW AND UNBOUNDED FOLLOWING','UNBOUNDED PRECEDING AND 2 FOLLOWING','2 FOLLOWING AND 4 FOLLOWING','1 PRECEDING AND 2 PRECEDING','2 FOLLOWING AND 1 FOLLOWING','0 PRECEDING AND 0 FOLLOWING','9223372036854775807 PRECEDING AND CURRENT ROW']
            row_queries=[]
            for frame in frames:
                row_queries.append('SELECT id,sum(id) OVER w AS s,count(*) OVER w AS n,count(label) OVER w AS c,min(id) OVER w AS lo,max(day) OVER w AS hi,avg(id) OVER w AS a FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id DESC ROWS BETWEEN '+frame+') ORDER BY id')
            row_queries.extend([
                'SELECT id,sum(price) OVER w AS s,count(price) OVER w AS n,avg(price) OVER w AS a FROM business.money WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,row_number() OVER w AS rn,sum(id) OVER w AS s,rank() OVER w AS r,dense_rank() OVER w AS d FROM business.items WINDOW w AS (PARTITION BY label ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 4 FOLLOWING) ORDER BY id',
                'SELECT id,sum(price) OVER w AS s,count(*) OVER w AS n FROM business.money WHERE id<0 WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,sum(price) OVER w AS s,count(price) OVER w AS n FROM business.money WHERE id=3 WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) ORDER BY id',
                'SELECT id,lo,hi FROM (SELECT id,sum(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS lo,sum(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS hi FROM business.items) s WHERE lo>10 ORDER BY id LIMIT 5',
            ])
            row_queries.extend([
                'SELECT id,sum(id) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id',
                'SELECT id,sum(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM business.items ORDER BY id',
            ])
            for sql in row_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")).fetchall();actual=query(sql)
                assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            # Fixed DuckDB 1.4.3's overflowing FOLLOWING start is not an oracle.
            huge='SELECT id,count(*) OVER w AS n,sum(id) OVER w AS s FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 9223372036854775807 FOLLOWING AND UNBOUNDED FOLLOWING) ORDER BY id'
            assert query(huge)==[[str(i),'0',None] for i in range(23)]
            for offset,state in [('(-1)','XX000'),('NULL','XX000')]:
                failed('SELECT sum(id) OVER (ORDER BY id ROWS BETWEEN '+offset+' PRECEDING AND CURRENT ROW) FROM business.items',state)
            sql='SELECT sum(id) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items'
            assert Counter(map(tuple,query(sql)))==Counter((str(sum(range(max(0,i-1),i+1))),) for i in range(23)),sql
            parameter_sql='SELECT id,sum(id) OVER (ORDER BY id ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING) AS s FROM business.items ORDER BY id'
            parse=b'rows_parameters\0'+parameter_sql.encode()+b'\0'+struct.pack('!HII',2,20,20)
            client.socket.sendall(packet(b'P',parse)+packet(b'S'));_,errors,_,_=client.read_until(b'Z');assert not errors,errors
            for index,(before,after,state) in enumerate([('1','2',None),('0','0',None),('4','1',None),('-1','0','XX000'),(None,'0','XX000')]):
                portal=('rows_parameters_'+str(index)).encode()
                values=[None if value is None else value.encode() for value in (before,after)]
                bind=portal+b'\0rows_parameters\0'+struct.pack('!HH',0,2)
                for value in values:bind+=struct.pack('!i',-1 if value is None else len(value))+(value or b'')
                bind+=struct.pack('!H',0)
                client.socket.sendall(packet(b'B',bind)+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,_,_=client.read_until(b'Z')
                if state:assert errors and errors[0]['C']==state,(rows,errors)
                else:
                    assert not errors,errors
                    expected=[[str(i),str(sum(range(max(0,i-int(before)),min(22,i+int(after))+1)))] for i in range(23)]
                    assert rows==expected,(rows,expected)
            (root/'rows-frame-acceptance.json').write_text(json.dumps({'queries':row_queries,'huge_following_query':huge,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS ROWS moving frames, empty/NULL, mixed ranks, extreme offsets and invalid bounds',flush=True)
        if args.case=='mixed-window':
            mixed_queries=[
                'SELECT id,rank() OVER w AS r,sum(price) OVER w AS s,dense_rank() OVER w AS d,count(*) OVER w AS n,row_number() OVER w AS rn FROM business.money WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY id',
                'SELECT id,sum(id) OVER w AS s,rank() OVER w AS r,count(*) OVER w AS n,dense_rank() OVER w AS d FROM business.items WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST) ORDER BY id',
                'SELECT id,row_number() OVER w AS rn,sum(id) OVER w AS s,count(*) OVER w AS n,rank() OVER w AS r FROM business.items WINDOW w AS (PARTITION BY label ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY id',
                'SELECT id,rank() OVER w AS r,avg(price) OVER w AS a,sum(price) OVER w AS s FROM business.money WINDOW w AS () ORDER BY id',
                'SELECT id,sum(price) OVER w AS s,rank() OVER w AS r FROM business.money WHERE id=3 WINDOW w AS (ORDER BY id) ORDER BY id',
                'SELECT id,sum(price) OVER w AS s,rank() OVER w AS r FROM business.money WHERE id<0 WINDOW w AS (ORDER BY id) ORDER BY id',
                'SELECT id,r,s FROM (SELECT id,rank() OVER w AS r,sum(id) OVER w AS s FROM business.items WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST)) t WHERE r<=2 OR s>100 ORDER BY id LIMIT 12',
                'SELECT id,r,s FROM (SELECT id,rank() OVER w AS r,sum(id) OVER w AS s FROM business.items WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST)) t WHERE r<=2 ORDER BY id',
                'SELECT id,r,s FROM (SELECT id,row_number() OVER w AS r,sum(id) OVER w AS s FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) t WHERE r<=4 AND s>=1 ORDER BY id',
                'SELECT id,rank() OVER w AS r,sum(price) OVER w AS s FROM business.money WHERE id=3 WINDOW w AS (ORDER BY id DESC NULLS FIRST) ORDER BY id',
            ]
            for sql in mixed_queries:
                expected=db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")).fetchall();actual=query(sql)
                assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            # Ties may choose any row order, but every function in the same
            # ROWS spec must observe that one order. Check against returned rn.
            tied="SELECT id,active,label,row_number() OVER w AS rn,count(*) OVER w AS n,sum(id) OVER w AS s,rank() OVER w AS r,dense_rank() OVER w AS d FROM business.items WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
            groups={}
            for row in query(tied):groups.setdefault(row[1],[]).append(row)
            assert sum(map(len,groups.values()))==23
            for rows in groups.values():
                total=0;previous=object();dense=0;rank=0
                for index,row in enumerate(sorted(rows,key=lambda row:int(row[3])),1):
                    total+=int(row[0])
                    if row[2]!=previous:dense+=1;rank=index;previous=row[2]
                    assert [int(value) for value in row[3:]]==[index,index,total,rank,dense],row
            sql='SELECT rank() OVER w,sum(id) OVER w FROM business.items WINDOW w AS (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)'
            assert Counter(map(tuple,query(sql)))==Counter((str(i+1),str(sum(range(max(0,i-1),i+1)))) for i in range(23)),sql
            sql='SELECT rank() OVER w,sum(id) FILTER(WHERE active) OVER w FROM business.items WINDOW w AS (ORDER BY id)'
            assert Counter(map(tuple,query(sql)))==Counter((str(i+1),None if i<2 else str(sum(j for j in range(i+1) if j%7 and j%2==0))) for i in range(23)),sql
            (root/'mixed-window-acceptance.json').write_text(json.dumps({'queries':mixed_queries,'tie_invariant_query':tied,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
            print('PASS mixed windows including shared ROWS tie order, NULL/empty, pushed filters and LIMIT',flush=True)

        if args.case in ('resident-windows','rank-window','mixed-window','window-aggregate','cumulative-window','rows-frame'):
            from pg_resident_windows import run_windows
            run_windows(case=args.case, client=client, db=db, failed=failed, literal=literal, pin=pin, query=query, root=root, typed=typed)
        if args.case in ('resident-relations','set-operations','outer-joins'):
            from pg_resident_relations import run_relations
            run_relations(case=args.case, client=client, db=db, literal=literal, query=query, root=root, typed=typed)
        if args.case == 'resident-values':
            from pg_resident_values import run_scalar_values
            run_scalar_values(client=client, query=query, root=root)
        if args.case == 'resident-values-comparison':
            from pg_resident_values import run_comparison_values
            run_comparison_values(client=client, query=query)
        if args.case == 'resident-values-conditional':
            from pg_resident_values import run_conditional_values
            run_conditional_values(client=client, query=query)
        if args.case == 'resident-values-text':
            from pg_resident_values import run_text_values
            run_text_values(client=client, failed=failed, native_oracle=native_oracle, query=query)
        if args.case == 'resident-values-numeric':
            from pg_resident_values import run_numeric_values
            run_numeric_values(client=client, failed=failed, native_oracle=native_oracle, query=query)
        if args.case == 'resident-values-prepared':
            from pg_resident_values import run_prepared_values
            run_prepared_values(client=client, db=db, failed=failed, literal=literal, native_baseline=native_baseline, native_oracle=native_oracle, pin=pin, query=query, root=root, typed=typed)
        if args.case in ('resident-aqe',):
            from pg_resident_aqe import run_aqe
            run_aqe(binary=binary, client=client, db=db, endpoint=endpoint, execute_native=execute_native,
                    literal=literal, observed_native_plan=observed_native_plan, peer_endpoint=peer_endpoint,
                    query=query, root=root, worker_endpoint=worker_endpoint)
        counters={ep:json.loads(run([binary,'worker-stats',ep])) for ep in [worker_endpoint,peer_endpoint]}
        if args.case is None:
            # The common query bag owns this aggregate fixture-usage check.
            # A focused AQE run may place only source tasks on one Worker.
            # Transport.Stats exposes execution starts and file transfer bytes,
            # not completed_attempts/exchange_bytes. Retain successful-attempt
            # evidence separately from the owned Workers' production logs.
            for ep,worker_root in [(worker_endpoint,root/'worker'),(peer_endpoint,root/'worker-peer')]:
                events=[json.loads(line) for path in (worker_root/'logs').glob('worker.log*')
                        for line in path.read_text().splitlines() if line.startswith('{')]
                completed=sum(event.get('event')=='attempt_diagnostic' and event.get('state')=='succeeded' and
                              event.get('worker')==ep and event.get('incarnation')==counters[ep]['incarnation']
                              for event in events)
                counters[ep]['observed_successful_attempts']=completed
                assert completed>0 and counters[ep]['executions']>0 and counters[ep]['bytes_sent']>0,(ep,counters[ep])
            (root/'operator-acceptance.json').write_text(json.dumps({'q96_sha256':pin['query_sha256']['q96.sql'],'q96_nonempty_rows':expected_q96,'partitions':3,'workers':counters,'scenario_owner':'pg_resident'},indent=2)+'\n')
        query('RESET search_path; RESET lemo.query_partitions')
        member=next(shlex.split(line) for line in run([binary,'cluster-members',endpoint]).splitlines()[1:]
                    if shlex.split(line)[3]==peer_endpoint)
        run([binary,'cluster-drain',endpoint,member[0]])
        peer_process.terminate();peer_process.wait(timeout=5)
        (root/'result.json').write_text(json.dumps({'status':'passed','scope':args.case or 'resident common bindings and representative queries','workers':counters},indent=2)+'\n')
        print('PASS resident PG '+(args.case or 'common bindings and representative queries'),root)
    finally:
        body_ok=sys.exc_info()[0] is None
        timing_phase('cleanup')
        cleanup_ok=False
        try:
            for client in clients:
                try:client.close()
                except Exception:pass
            if started:run([install/'bin/pg_ctl','-D',frontend/'data','-m','fast','-w','stop'])
            for p in reversed(children):
                if p.poll() is None:p.terminate()
                try:p.wait(timeout=5)
                except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
            for log in logs:log.close()
            if body_ok and args.case=='trace-contract':
                records=[]
                for path in root.rglob('*.log'):
                    for line in path.read_text(errors='replace').splitlines():
                        try:record=json.loads(line)
                        except ValueError:continue
                        if isinstance(record,dict) and 'event' in record:records.append(record)
                spans=[r for r in records if r['event']=='rpc_span']
                clients={r['span_id']:r for r in spans if r['side']=='CLIENT'}
                paired=[r for r in spans if r['side']=='SERVER' and r['parent_span_id'] in clients]
                assert paired and all(r['trace_id']==clients[r['parent_span_id']]['trace_id'] for r in paired),'RPC client/server trace mismatch'
                links=[r for r in records if r['event']=='rpc_task_link' and r['state']=='succeeded']
                assert links,'completed Worker notifications have no submission links'
                linked={r['query_id'] for r in links}
                # Public QueryService request IDs and Coordinator computation IDs
                # are distinct contracts; use the owner's authoritative mapping.
                wanted=set(trace_session_queries['on']+trace_session_queries['off'])
                computations={r['request_id']:r['query_id'] for r in records
                    if r.get('event')=='query_state' and r.get('request_id') in wanted and r.get('query_id')}
                assert wanted<=computations.keys(),('missing request/computation identity mapping',wanted,computations)
                assert {computations[q] for q in trace_session_queries['on']}<=linked,('session trace did not reach Worker',trace_session_queries,computations,linked)
                assert not {computations[q] for q in trace_session_queries['off']}&linked,('untraced session emitted task trace',trace_session_queries,computations,linked)
                print('PASS session trace on/off, RESET/SET LOCAL, concurrent sessions and post-cancel isolation',flush=True)
                assert any(r['method'].endswith('/TaskStatusUpdates') for r in spans),'status notification RPC missing'
                assert not any(root.rglob('*.intervals')) and not any(root.rglob('gateway-timings.json')),'retired trace files generated'
                print('PASS RPC trace boundaries paired=%s task_links=%s' % (len(paired),len(links)),flush=True)
            cleanup_frontend(root, frontend, succeeded=body_ok)
            cleanup_ok=True
        finally:
            if completion_gate is not None:
                completion_gate.proxy.close()
            timing_finish(body_ok,cleanup_ok)
if __name__=='__main__':main()
