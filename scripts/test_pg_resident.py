#!/usr/bin/env python3
"""Actual resident PG Portal engine -> owned plan -> master/Worker -> native rows."""
import argparse
import getpass
import ctypes
import hashlib
import os
import json
import math
import sys
import signal
import shutil
import shlex
from collections import Counter
from decimal import Decimal
from pathlib import Path
from test_fixture_cleanup import cleanup_frontend
import socket
import struct
import subprocess
import tempfile
import time
import duckdb
from test_pg_custom_scan import Client,packet
from test_worker_resources import rpc
from pg_frontend import identifier
from native_oracle_sql import native_count_sql as oracle_count_sql,native_numeric_sql as oracle_numeric_sql,prepared_definition,prepared_reference
ROOT=Path(__file__).resolve().parents[1]

def literal(s):return "'"+str(s).replace("'","''")+"'"
def native_subquery_wire(wire):
    assert wire.startswith('CSPARK_NATIVE_QUERY '),wire
    composition=shlex.split(wire)[2]
    assert composition.startswith('CSPARK_NATIVE_COMPOSITION ') and '{QUERY' not in composition,composition
    assert any(line.startswith('subqueries ') and int(line.split()[1])>0 for line in composition.splitlines()),composition
    return composition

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
    ddl=execute('SELECT pg_catalog.cspark_source_ddl('+','.join(literal(s) for s in [schema,relation,source])+')')
    assert len(ddl)==1 and len(ddl[0])==1 and ddl[0][0],ddl
    execute('BEGIN; CREATE SCHEMA IF NOT EXISTS '+identifier(schema)+'; '+ddl[0][0]+'; COMMIT')

def assert_shared_hash_join(physical):
    exchanges=[shlex.split(line) for line in physical.splitlines()
               if line.startswith('exchange ') and ' kind 0 buckets 3 key_field 2' in line]
    assert len(exchanges)==1,physical
    exchange=exchanges[0][1]
    stage=None;task=None;reads={}
    for line in physical.splitlines():
        fields=shlex.split(line) if line.startswith(('stage ','task ','read_port ')) else []
        if fields and fields[0]=='stage':stage=int(fields[1])
        elif fields and fields[0]=='task':task=int(fields[1])
        elif fields and fields[0]=='read_port' and fields[3]=='2' and fields[5]==exchange:
            reads.setdefault((stage,task),set()).add(int(fields[1]))
    # Both Join sides retain separate read ports into the same three buckets.
    assert len(reads)==3 and {task for _,task in reads}=={0,1,2},physical
    assert all(len(ports)==2 for ports in reads.values()),physical

# These focused cases do not consume the original-schema TPC-DS fixtures.
# Unknown/manual cases retain the full fixture rather than silently losing inputs.
FOCUSED_WITHOUT_TPCDS = frozenset({
    'physical-boundary-contracts', 'physical-computation-contracts', 'physical-closed-inputs', 'physical-cte-inputs', 'physical-chain-audit', 'physical-evaluation-demand', 'physical-shared-prefix-rows', 'physical-row-domains', 'physical-expression-keys', 'physical-input-reads', 'physical-order-demand', 'physical-result-contract', 'physical-multi-window', 'physical-hidden-order', 'physical-pipeline', 'physical-operators-first-batch', 'physical-combinations', 'physical-runtime-boundaries',
    'native-default', 'native-set-scope', 'native-analyzer', 'native-lifecycle', 'native-with-ties', 'native-sql-udf', 'native-query', 'native-values', 'native-relations', 'native-subqueries',
    'network-frontend-boundaries', 'conditional-decimal-avg', 'scalar-boundary',
    'domain-adoption', 'statistics-contract', 'optimizer',
    'optimizer-next', 'optimizer-audit', 'physical-properties', 'boolean-exists',
    'compound-exists', 'comparison-exists', 'expression-exists', 'scalar-consumers',
    'integer-series', 'timestamptz-range', 'count-domains', 'regr-demand',
    'aggregate-demand', 'time-range', 'calendar-range', 'deferred-scalar',
    'values-subqueries', 'floating-range', 'range-offsets', 'ntile',
    'extension-assessment', 'exists-subquery', 'literal-values', 'cast-boundary',
    'lazy-offset', 'window-values', 'window-frames', 'quantified-subquery',
    'fractional-ranking', 'lag-lead', 'window-initialization', 'calendar-expression',
    'window-prefix', 'sql-udf-contract', 'uuid', 'blob', 'timestamp', 'temporal',
    'integer-types',
})

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('executable',type=Path);parser.add_argument('deps',type=Path);parser.add_argument('module',type=Path)
    parser.add_argument('--case',choices=['tpcds-local', 'tpcds-cardinality-audit', 'physical-boundary-contracts', 'physical-computation-contracts', 'physical-closed-inputs', 'physical-cte-inputs', 'physical-chain-audit', 'physical-evaluation-demand', 'physical-shared-prefix-rows', 'physical-row-domains', 'physical-expression-keys', 'physical-input-reads', 'physical-order-demand', 'physical-result-contract', 'physical-multi-window', 'physical-hidden-order', 'physical-runtime-boundaries', 'physical-combinations', 'physical-operators-first-batch', 'physical-pipeline', 'native-default', 'native-set-scope', 'native-analyzer', 'native-lifecycle', 'native-with-ties', 'native-sql-udf', 'native-generators', 'native-query', 'native-values', 'native-relations', 'native-subqueries', 'conditional-decimal-avg', 'network-frontend-boundaries', 'domain-adoption', 'optimizer-audit', 'statistics-contract', 'optimizer-next', 'optimizer', 'physical-properties', 'mixed-group-boundaries', 'mixed-group-control', 'grouped-local-having', 'grouped-local-boundaries', 'cte-having-candidate', 'having-only-boundaries', 'having-only-correlation', 'row-having-witness', 'row-having-input', 'mixed-having-control', 'mixed-aggregate-having', 'having-input-witness', 'aggregate-having-input', 'aggregate-result-control', 'multi-aggregate', 'nested-grouped-aggregate', 'nested-aggregate', 'nested-aggregate-audit', 'nested-distinct-hash', 'nested-slice-distinct', 'nested-slice-sort', 'nested-slice-order', 'nested-slice', 'deferred-error', 'nested-slice-audit', 'derived-slice-demand', 'cte-slice-demand', 'slice-combination-audit', 'parameter-acl', 'parameter-prefix', 'parameter-slice', 'slice-guard', 'constant-slice', 'parameter-slice-audit', 'global-aggregate-slice', 'correlated-slice', 'correlated-top-one', 'postgroup-quantified', 'grouped-distinct', 'mixed-distinct', 'distinct-quantified', 'distinct-scalar', 'distinct-scalar-audit', 'mixed-numeric-quantified', 'grouped-quantified', 'aggregate-quantified', 'simple-case-nested', 'conditional-nested-cardinality', 'grouped-nested-cardinality', 'nested-cardinality', 'implicit-partition-prefix', 'partition-window-prefix', 'filtered-window-aggregate', 'filtered-window-prefix', 'window-consumer-audit', 'typed-scalar', 'nested-scalar', 'correlated-quantified', 'closeout-audit', 'window-prefix', 'grouping-series', 'expression-exists', 'boolean-exists', 'compound-exists', 'comparison-exists', 'window-initialization', 'calendar-expression', 'aggregate-demand', 'extension-assessment', 'lazy-offset', 'window-values', 'window-frames', 'quantified-subquery', 'fractional-ranking', 'lag-lead', 'distinct-on', 'rank-frames', 'join-using', 'integer-types', 'temporal', 'timestamp', 'blob', 'uuid', 'shuffle', 'regression-means', 'regr-count', 'text-repeat', 'cte-inline', 'correlation', 'covariance', 'local-distinct', 'multi-group-partial', 'count-partial', 'window-multi-count', 'multi-count', 'duplicate-labels', 'count-arity-contract', 'computed-join', 'concat-ws', 'extrema', 'null-if', 'text-padding', 'boolean-tests', 'null-safe-equality', 'builtin-permissions', 'builtin-permission-probe', 'date-extract', 'top-k', 'statistical-aggregates', 'sql-udf-contract', 'boolean-aggregate', 'float32', 'smallint', 'numeric-functions', 'rows-frame', 'mixed-window', 'aggregate-filter', 'aggregate-distinct', 'text-functions', 'decimal-comparison', 'mark-subquery', 'scalar-subquery', 'grouping-sets', 'outer-joins', 'set-operations', 'window-aggregate', 'rank-window', 'cumulative-window'],help='focused operator integration; skips unrelated lifecycle scenarios')
    parser.add_argument('--timing',action='store_true',default=os.environ.get('CSPARK_RESIDENT_TIMING')=='1',help='write non-overlapping fixture/startup/scenario/cleanup timings')
    args=parser.parse_args();assert os.environ.get('CSPARK_PRIVATE_PG_DEBUG')!='1';binary=args.executable.resolve();install=args.deps.resolve()/'install';module=args.module.resolve()
    if args.case == 'tpcds-cardinality-audit':
        dataset = Path(os.environ['CSPARK_TPCDS_DATASET']).resolve()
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
        root = Path(tempfile.mkdtemp(prefix='tpcds-local-', dir=ROOT/'runs'))
        print('artifacts='+str(root), flush=True)
        tpcds_aqe = os.environ.get('CSPARK_TPCDS_AQE', 'off')
        assert tpcds_aqe in ('on', 'off'), 'CSPARK_TPCDS_AQE must be on or off'
        command = [sys.executable, str(ROOT/'scripts/tpcds_baseline.py'),
                        '--binary', str(binary), '--module', str(module), '--deps', str(args.deps.resolve()),
                        '--dataset', os.environ.get('CSPARK_TPCDS_DATASET', str(root/'dataset')), '--output', str(root/'observation'),
                        '--scale', '0.01', '--aqe', tpcds_aqe]
        if os.environ.get('CSPARK_TPCDS_QUERIES'):
            command += ['--queries-dir', os.environ['CSPARK_TPCDS_QUERIES']]
        if os.environ.get('CSPARK_TPCDS_TELEMETRY') == '1':
            command += ['--telemetry']
        diagnostic_timeout = os.environ.get('CSPARK_TPCDS_DIAGNOSTIC_TIMEOUT_SECONDS')
        if diagnostic_timeout is not None:
            diagnostic_timeout = int(diagnostic_timeout)
            assert 20 < diagnostic_timeout <= 3600, 'diagnostic timeout must be in 21..3600 seconds'
            command += ['--timeout', str(diagnostic_timeout), '--coordinator-timeout-ms', str(diagnostic_timeout * 1000)]
            print('DIAGNOSTIC extended timeout; does not satisfy the 20-second baseline', flush=True)
        selected = list(range(1,100))
        if os.environ.get('CSPARK_TPCDS_QUERY_IDS'):
            selected = [int(value) for value in os.environ['CSPARK_TPCDS_QUERY_IDS'].split(',')]
            assert selected and len(set(selected)) == len(selected) and all(1 <= value <= 99 for value in selected)
            for number in selected:
                command += ['--query', str(number)]
        subprocess.run(command, check=True)
        report = json.loads((root/'observation/report.json').read_text())
        assert report['status'] == 'completed' and [row['query'] for row in report['queries']] == selected, report['status']
        print('PASS TPC-DS observation complete: '+str(len(selected))+' queries (query failures are recorded, not passes)', flush=True)
        return
    root=Path(tempfile.mkdtemp(prefix='pg-resident-',dir=ROOT/'runs'));frontend=root/'frontend';sockets=Path(tempfile.mkdtemp(prefix='cspark-resident-'))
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
    def run(argv):
        p=subprocess.run(list(map(str,argv)),capture_output=True,text=True,timeout=30)
        if p.returncode:raise RuntimeError(str(argv)+'\n'+p.stdout+p.stderr)
        return p.stdout
    def start(argv,label):
        path=root/(label+'.log');log=path.open('w');logs.append(log);p=subprocess.Popen(list(map(str,argv)),stdout=log,stderr=log,env=dict(os.environ,CSPARK_WORKER_SLOTS='1'));children.append(p)
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            if p.poll() is not None:raise RuntimeError(path.read_text())
            for line in path.read_text().splitlines():
                if line.startswith(label.split('-')[0]+'='):return line.split()[0].split('=',1)[1]
            time.sleep(.02)
        raise RuntimeError('startup deadline '+str(path))
    try:
        file=root/'source.parquet';db=duckdb.connect();db.execute("CREATE MACRO cspark_c_lower(value) AS translate(value,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')");db.execute("COPY (SELECT i::BIGINT user_id, CASE WHEN i%7=0 THEN NULL ELSE i END::BIGINT amount FROM range(1000) t(i)) TO "+literal(file)+" (FORMAT PARQUET)")
        native_files={}
        if args.case=='native-query':
            native_files={name:root/(name+'.parquet') for name in ['native_values','native_empty','native_hot','native_range_values']}
            db.execute("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,11),(NULL,30),(2,NULL),(-1,70),(99999,80)) t(user_id,amount)) TO "+literal(native_files['native_values'])+" (FORMAT PARQUET)")
            db.execute("COPY (SELECT * FROM read_parquet("+literal(file)+") WHERE false) TO "+literal(native_files['native_empty'])+" (FORMAT PARQUET)")
            db.execute("COPY (SELECT 1::BIGINT user_id,i::BIGINT amount FROM range(10000) t(i)) TO "+literal(native_files['native_hot'])+" (FORMAT PARQUET)")
            db.execute("COPY (SELECT id::BIGINT AS id,g::BIGINT AS g,n::DECIMAL(12,3) AS n,n::FLOAT AS r,d::DATE AS d,t::TIME AS t,ts::TIMESTAMP AS ts,tz::TIMESTAMPTZ AS tz FROM (VALUES (1,1,'0.125','2024-01-31','23:30:00','2024-01-31 23:30:00','2024-01-31 23:30:00+00'),(2,1,'1.500','2024-02-29','00:30:00','2024-02-29 00:30:00','2024-02-29 00:30:00+00'),(3,1,'1.500','2024-02-29','00:30:00','2024-02-29 00:30:00','2024-02-29 00:30:00+00'),(4,2,'3.125','2024-03-01','12:00:00','2024-03-01 12:00:00','2024-03-01 12:00:00+00'),(5,2,NULL,NULL,NULL,NULL,NULL),(6,NULL,'4.000','2024-03-31','23:59:59','2024-03-31 23:59:59','2024-03-31 23:59:59+00')) v(id,g,n,d,t,ts,tz)) TO "+literal(native_files['native_range_values'])+" (FORMAT PARQUET)")
        typed=root/'typed.parquet';db.execute("COPY (SELECT i::INTEGER AS id, (i*10)::BIGINT AS amount,CASE WHEN i%5=0 THEN NULL ELSE '你好' END::VARCHAR AS label,CASE WHEN i%7=0 THEN NULL ELSE i%2=0 END::BOOLEAN AS active, DATE '2026-10-23' AS day FROM range(23) t(i)) TO "+literal(typed)+" (FORMAT PARQUET)")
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
        if args.case=='optimizer-audit':
            path=root/'audit_values.parquet'
            db.execute("COPY (SELECT i::BIGINT id,CASE WHEN i<900 THEN 0 ELSE 1+i%10 END::BIGINT k,CASE WHEN i<900 THEN 0 ELSE 1+i%10 END::BIGINT g,CASE WHEN i%5=0 THEN NULL ELSE i END::BIGINT nullable,CASE WHEN i%2=0 THEN 'x' ELSE 'yy' END::VARCHAR AS label FROM range(1000) t(i)) TO "+literal(path)+" (FORMAT PARQUET)")
            optimizer_tables.append(('audit_values',path))
        master_args=[binary,'coordinator-serve','127.0.0.1:0',root/'master','--table','orders='+str(file),'--table','items='+str(typed),'--table','money='+str(money),'--table','money_overflow='+str(money_overflow),'--frontend-role',getpass.getuser(),'--frontend-role','cspark_reader','--frontend-role','native_window_reader','--frontend-role','cspark_generator_reader','--consumer-lease-ms','2500']
        master_args.extend(['--table','floating='+str(floating_file),'--table','small_numbers='+str(small_file),'--table','real_numbers='+str(real_file),'--table','date_values='+str(dates_file),'--table','date_infinite='+str(date_inf_file)])
        for name,path in statistics_tables:master_args.extend(['--table',name+'='+str(path)])
        for name,path in optimizer_tables:master_args.extend(['--table',name+'='+str(path)])
        if args.case=='integer-types':
            for name,path in integer_files.items():master_args.extend(['--table',name+'='+str(path)])
        if args.case=='temporal':
            for name,path in temporal_files.items():master_args.extend(['--table',name+'='+str(path)])
        if args.case=='timestamp':master_args.extend(['--table','timestamp_values='+str(timestamp_file)])
        if args.case=='blob':master_args.extend(['--table','blob_values='+str(blob_file)])
        if args.case=='uuid':master_args.extend(['--table','uuid_values='+str(uuid_file)])
        for name in extra_tables:
            path=root/(name+'.parquet');db.execute('COPY '+name+' TO '+literal(path)+' (FORMAT PARQUET)')
            master_args.extend(['--table',name+'='+str(path)])
        for name,path in using_files.items():master_args.extend(['--table',name+'='+str(path)])
        if args.case=='optimizer':master_args.extend(['--native-optimizer-rule','join-order=on','--aqe-rule','broadcast=off','--aqe-rule','avoid-sparse-broadcast=on'])
        if args.case=='optimizer-next':master_args.extend(['--native-optimizer-rule','join-order=on'])
        if args.case=='physical-input-reads':master_args.extend(['--join-strategy','broadcast-right'])
        for name,path in native_files.items():master_args.extend(['--table',name+'='+str(path)])
        # The full lifecycle fixture observes Shuffle -> AQE broadcast below.
        # Initial Auto MapJoin would remove that transition before execution.
        if args.case is None:master_args.extend(['--join-strategy','shuffle'])
        (root/'fixture-manifest.json').write_text(json.dumps({
            'case':args.case, 'tpcds_fixtures':args.case not in FOCUSED_WITHOUT_TPCDS,
            'common_checks_owner':'pg_resident', 'common_checks_executed':args.case is None,
            'tables':[str(master_args[i+1]).split('=',1)[0] for i,arg in enumerate(master_args) if arg=='--table'],
        },indent=2)+'\n')
        timing_phase('coordinator_start')
        endpoint=start(master_args,'coordinator')
        master_process=children[-1]
        timing_phase('worker_start')
        worker_endpoint=start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker'],'worker');worker_process=children[-1]
        if args.case in ('physical-boundary-contracts', 'physical-computation-contracts','physical-closed-inputs','physical-row-domains','physical-expression-keys','physical-input-reads','physical-order-demand','physical-result-contract','physical-multi-window','physical-hidden-order','physical-combinations','physical-operators-first-batch','physical-pipeline','native-query','native-values','native-relations','native-subqueries'):start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'native-worker'],'worker-native')
        timing_phase('frontend_init')
        password=root/'password';password.write_text('resident-test-password\n');password.chmod(0o600)
        run([sys.executable,ROOT/'scripts/pg_frontend.py','init',frontend,'--deps',args.deps,'--module',module,'--master',endpoint,'--port','55439','--socket-dir',sockets,'--listen','','--password-file',password,'--auth-local','trust'])
        timing_phase('frontend_start_bootstrap')
        run([sys.executable,ROOT/'scripts/pg_frontend.py','start',frontend]);started=True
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
        policy_masters={}
        def native_request(options):
            assert len(options)%2==0,options
            saved=None;partitions=2;policy=[]
            registered={str(master_args[i+1]).split('=',1)[0]:str(master_args[i+1]).split('=',1)[1]
                        for i,key in enumerate(master_args) if key=='--table'}
            for key,value in zip(options[::2],options[1::2]):
                if key=='--native-query':assert saved is None; saved=Path(value)
                elif key=='--partitions':partitions=int(value)
                elif key=='--table':
                    name,path=str(value).split('=',1);assert registered.get(name)==path,(name,path,registered.get(name))
                else:
                    assert key in ('--join-strategy','--native-optimizer-rule','--aqe-rule','--aqe'),key
                    policy.extend([key,str(value)])
            assert saved is not None and 1<=partitions<=10000,options
            return saved,partitions,policy
        def policy_master(policy,execute=False):
            key=tuple(policy)+(os.environ.get('CSPARK_AQE_DIAGNOSTICS',''),)
            if key not in policy_masters:
                directory=root/('policy-master-'+str(len(policy_masters)))
                # Source and authorization configuration is shared; every replay
                # starts from production policy defaults, then its explicit options.
                arguments=list(master_args[:4]);arguments[3]=directory
                policy_keys={'--join-strategy','--native-optimizer-rule','--aqe-rule','--aqe'}
                for option,value in zip(master_args[4::2],master_args[5::2]):
                    if option not in policy_keys:arguments.extend([option,value])
                arguments.extend(policy)
                address=start(arguments,'coordinator-policy-'+str(len(policy_masters)))
                policy_masters[key]=[address,directory,False]
            entry=policy_masters[key]
            if execute and not entry[2]:
                start([binary,'join-worker',entry[0],'127.0.0.1:0',entry[1].with_name(entry[1].name+'-worker')],
                      'worker-policy-'+str(list(policy_masters).index(key)))
                deadline=time.monotonic()+15
                while True:
                    text=run([binary,'cluster-members',entry[0]])
                    if len(text.splitlines())>1:break
                    assert time.monotonic()<deadline,text
                    time.sleep(.03)
                entry[2]=True
            return entry[0],entry[1]
        def explain_native(options):
            from grpc_transport import channel,call,_messages
            saved,partitions,policy=native_request(options);address,_=policy_master(policy)
            request=_messages().PlanExplanationRequest(principal=getpass.getuser(),partitions=partitions,plan=saved.read_bytes())
            with channel(address) as connection:response=call(connection,'Cluster','ExplainPlan',request,timeout=30)
            assert not response.HasField('error'),response
            return response.description
        def execute_native(job,options):
            saved,partitions,policy=native_request(options);address,directory=policy_master(policy,execute=True)
            output=run([binary,'cluster-sql',address,job,'--native-query',saved,'--principal',getpass.getuser(),
                        '--partitions',str(partitions)])
            identity=next(line.split('request_id=',1)[1] for line in output.splitlines() if 'accepted request_id=' in line)
            execution=next(directory.glob('session-*/'+identity))
            for name in ('execution.plan','aqe-diagnostics.json','stage-statistics.txt'):
                if (execution/name).is_file():shutil.copy2(execution/name,job/name)
            return output
        run([sys.executable,ROOT/'scripts/pg_frontend.py','bind',frontend,'--schema','business','--relation','orders','--source','orders'])
        bind_test_source(sockets/'.s.PGSQL.55439', 'items', 'items')
        bind_test_source(sockets/'.s.PGSQL.55439', 'money', 'money')
        for name in extra_tables+['money_overflow','floating','small_numbers','real_numbers','date_values','date_infinite']+list(using_files):
            bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        for name,path in statistics_tables:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        for name,path in optimizer_tables:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='uuid':bind_test_source(sockets/'.s.PGSQL.55439', 'uuid_values', 'uuid_values')
        if args.case=='integer-types':
            for name in integer_files:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='temporal':
            for name in temporal_files:bind_test_source(sockets/'.s.PGSQL.55439', name, name)
        if args.case=='timestamp':bind_test_source(sockets/'.s.PGSQL.55439', 'timestamp_values', 'timestamp_values')
        if args.case=='blob':bind_test_source(sockets/'.s.PGSQL.55439', 'blob_values', 'blob_values')
        for name in native_files:bind_test_source(sockets/'.s.PGSQL.55439',name,name)
        timing_phase('scenario_execution')
        def failed(sql,state):
            rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']==state,(sql,errors,rows)
        def native_oracle(sql,ordered=True,reference=None,error=None,integer_slots=()):
            """Compare every value and public field against the pinned native engine."""
            assert duckdb.__version__=='2.0.0',duckdb.__version__
            reference=(reference or prepared_reference(sql,oracle_prepared)).replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','money').replace('business.date_values','read_parquet('+literal(dates_file)+')')
            reference=oracle_count_sql(oracle_numeric_sql(reference))
            if error is not None:
                state,message=error
                try:db.execute(reference).fetchall()
                except duckdb.Error as failure:assert message.casefold() in str(failure).casefold(),(sql,str(failure),message)
                else:raise AssertionError(('native oracle did not fail',sql))
                rows,errors,_,_=client.query(sql)
                assert not rows and errors and errors[0]['C']==state and message.casefold() in errors[0]['M'].casefold(),(sql,rows,errors)
                return {'sql':sql,'sqlstate':state,'message':message,'oracle':'DuckDB 2.0.0'}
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
            assert len(fields)==len(native_types) and (actual==wanted if ordered else Counter(actual)==Counter(wanted)),(sql,rows,expected,fields,native_types)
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
                ('union_source_widths','SELECT user_id AS key,amount AS val FROM business.orders WHERE user_id<3 UNION ALL SELECT id::bigint AS key,amount AS val FROM business.items WHERE id<3 ORDER BY key,val NULLS FIRST',['key','val']),
                ('union_reordered_columns','SELECT amount AS first_value,user_id AS second_value FROM business.orders WHERE user_id<3 UNION ALL SELECT id::bigint AS first_value,amount AS second_value FROM business.items WHERE id<3 ORDER BY first_value NULLS FIRST,second_value',['first_value','second_value']),
                ('union_duplicate_branch','SELECT user_id,amount FROM business.orders WHERE user_id<3 UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<3 ORDER BY user_id,amount NULLS FIRST',['user_id','amount']),
                ('union_empty_consumer','SELECT key,sum(val::double precision) AS total FROM (SELECT user_id AS key,amount AS val FROM business.orders WHERE user_id<0 UNION ALL SELECT id::bigint AS key,amount AS val FROM business.items WHERE id<4) u WHERE key>0 GROUP BY key ORDER BY key',['key','total']),
            ]
            records=[]
            for name,sql,names in scenarios:
                print('RUN physical-boundary-contracts '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                reference=sql.replace('business.orders','read_parquet('+literal(file)+')')
                record=native_oracle(sql,reference=reference,ordered=True)
                assert record['field_names']==names,(name,record['field_names'])
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                (root/'physical-boundary-contracts.json').write_text(json.dumps({'status':'running','scenarios':records},indent=2)+'\n')
                print('PASS physical-boundary-contracts '+name,flush=True)
            sql='SELECT (SELECT amount FROM business.orders WHERE user_id<2) AS chosen'
            record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),error=('XX000','more than one row'))
            record.update(name='scalar_multiple_rows');records.append(record)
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
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
                record.update(name=name,explain=explanation);records.append(record)
                print('PASS physical-hidden-order '+name,flush=True)
            (root/'physical-hidden-order.json').write_text(json.dumps({'status':'passed','scenarios':records},indent=2)+'\n')
            print('PASS resident PG physical-hidden-order',root)
            return
        if args.case=='physical-runtime-boundaries':
            client.socket.settimeout(30)
            incarnation=next(token.split('=',1)[1] for token in (root/'worker.log').read_text().split() if token.startswith('incarnation='))
            def capacity():return list(map(int,rpc(worker_endpoint,7,json.dumps(incarnation)).split()))
            def diagnostics():return rpc(endpoint,6,'CSPARK_CLUSTER 1 diagnostics')
            def drained():
                deadline=time.monotonic()+10
                while True:
                    status=diagnostics();slots,running,queued=capacity()
                    if 'CSPARK_QUERIES 1 0' in status and running==0 and queued==0:return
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
                ('three_way_join','SELECT l.user_id,l.amount AS a,r.amount AS b,t.amount AS c FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id JOIN business.orders t ON r.user_id=t.user_id WHERE l.user_id<4 ORDER BY l.user_id,a,b,c LIMIT 7',True),
                ('nested_aggregate','SELECT q.user_id,MAX(q.total) AS peak FROM (SELECT user_id,SUM(amount::double precision) AS total FROM business.orders GROUP BY user_id) q GROUP BY q.user_id HAVING MAX(q.total)>0 ORDER BY peak DESC,q.user_id LIMIT 4',True),
                ('shared_aggregate_consumers','WITH shared AS MATERIALIZED (SELECT user_id,SUM(amount::double precision) AS total FROM business.orders WHERE user_id<8 GROUP BY user_id) SELECT l.user_id,l.total AS a,r.total AS b FROM shared l JOIN shared r ON l.user_id=r.user_id WHERE l.total>0 ORDER BY a DESC,l.user_id LIMIT 4',True),
                ('exists_group_having','SELECT l.user_id,SUM(l.amount::double precision) AS total FROM business.orders l WHERE EXISTS (SELECT 1 FROM business.orders r WHERE r.user_id=l.user_id AND r.amount>0) GROUP BY l.user_id HAVING SUM(l.amount::double precision)>0 ORDER BY total DESC,l.user_id LIMIT 4',True),
                ('union_group_having','SELECT q.user_id,SUM(q.amount::double precision) AS total FROM (SELECT user_id,amount FROM business.orders WHERE user_id<5 UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<3) q GROUP BY q.user_id HAVING SUM(q.amount::double precision)>0 ORDER BY total DESC,q.user_id LIMIT 4',True),
                ('window_filter_slice','SELECT q.user_id,q.amount,q.position FROM (SELECT user_id,amount,ROW_NUMBER() OVER (PARTITION BY amount ORDER BY user_id) AS position FROM business.orders) q WHERE q.position=1 ORDER BY q.amount NULLS FIRST,q.user_id LIMIT 5',True),
                ('grouping_having_slice','SELECT user_id,GROUPING(user_id)::bigint AS mask,COUNT(*)::bigint AS n FROM business.orders GROUP BY GROUPING SETS ((user_id),()) HAVING COUNT(*)>0 ORDER BY mask DESC,user_id NULLS FIRST LIMIT 5',True),
                ('empty_join_aggregate','SELECT SUM(r.amount::double precision) AS total FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<0 HAVING COUNT(*)=0',False),
            ]
            records=[]
            for name,sql,ordered in scenarios:
                print('RUN physical-combinations '+name,flush=True)
                explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
                (root/'last-physical-plan.json').write_text(json.dumps({'sql':sql,'explain':explanation},indent=2)+'\n')
                record=native_oracle(sql,reference=sql.replace('business.orders','read_parquet('+literal(file)+')'),ordered=ordered)
                assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
                assert 'strategy "explicit physical plan / materialized regions"' in explanation['Distributed Plan'],explanation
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
            query('SET cspark.native_planning=on')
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
            assert query('SHOW cspark.native_planning')==[['on']]
            assert query('SELECT 1')==[['1']]
            query('SET plan_cache_mode=force_generic_plan')
            query('PREPARE native_default_cached(bigint) AS SELECT count(*) FROM business.orders WHERE user_id>$1')
            assert query('EXECUTE native_default_cached(997)')==[['2']]
            before=json.loads(query('EXPLAIN (FORMAT JSON) EXECUTE native_default_cached(997)')[0][0])[0]
            assert before['Planning Path']=='native' and before['Fallback'].startswith('disabled'),before
            query('SET cspark.native_planning=off')
            assert query('EXECUTE native_default_cached(998)')==[['1']]
            after=json.loads(query('EXPLAIN (FORMAT JSON) EXECUTE native_default_cached(997)')[0][0])[0]
            assert after['Planning Path']=='native' and after['Distributed Plan']==before['Distributed Plan'],after
            for sql in ['SELECT count(*) FROM business.orders','PREPARE native_default_denied AS SELECT count(*) FROM business.orders']:
                failed(sql,'0A000')
            assert query('SELECT 1')==[['1']]
            query('SET cspark.native_planning=on; DEALLOCATE native_default_cached; SET plan_cache_mode=auto')
            assert query('SELECT count(*) FROM business.orders')==[['1000']]
            (root/'native-default.json').write_text(json.dumps({'default':'on','off_new_business_refused':True,'cached_generic_native_preserved':True,'system_sql_preserved':True},indent=2)+'\n')
            print('PASS default native planning/new preparation fence/cached native Portal',root)
            return
        if args.case=='native-set-scope':
            query('SET cspark.native_planning=on')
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
            query('SET cspark.native_planning=on')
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
            saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal('SELECT id/2 AS quotient FROM business.items WHERE id=3')+')')[0][0])
            description=explain_native(['--native-query',saved,'--table','items='+str(typed)])
            assert 'native_fragment' in description and 'planning_path legacy' not in description,description
            (root/'native-master-sql-explain.log').write_text(description)
            (root/'native-analyzer.json').write_text(json.dumps({'queries':evidence,'unbounded_numeric_output_rejected':True,'fixed_numeric_parameter_supported':True},indent=2)+'\n')
            print('PASS unified native Analyzer arithmetic/aggregate/public parameter provenance',root)
            return
        if args.case=='native-lifecycle':
            query('SET cspark.native_planning=on; SET cspark.batch_rows=4')
            rows,errors,average_desc,_=client.query('SELECT AVG(amount) AS mean FROM business.orders')
            assert not errors and math.isclose(float(rows[0][0]),db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0],rel_tol=1e-12),(rows,errors)
            at=average_desc.index(b'\0',2)+1;assert struct.unpack_from('!I',average_desc,at+6)[0]==701,average_desc
            assert query('SELECT AVG(amount) FROM business.orders WHERE user_id<0')==[[None]]

            def diagnostics():return rpc(endpoint,6,'CSPARK_CLUSTER 1 diagnostics')
            def empty_registry(timeout=6):
                deadline=time.monotonic()+timeout
                while 'CSPARK_QUERIES 1 0' not in diagnostics():
                    assert time.monotonic()<deadline,diagnostics();time.sleep(.02)
            def engine_stats():return {k:int(v) for k,v in (item.split('=') for item in query('SELECT pg_catalog.cspark_execution_stats()')[0][0].split())}
            query('BEGIN');failed('SELECT COUNT(*) FROM business.orders','25006');query('ROLLBACK')
            query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');failed('SELECT COUNT(*) FROM business.orders','0A000');query('ROLLBACK')
            from test_pg_parameters import check_parameters
            parameters=check_parameters(client,query,failed,engine_stats,empty_registry,native=True)
            query('BEGIN READ ONLY; DECLARE native_cursor NO SCROLL CURSOR FOR SELECT id FROM business.items')
            assert len(query('FETCH FORWARD 2 FROM native_cursor'))==2
            assert len(query('FETCH FORWARD ALL FROM native_cursor'))==21
            query('SAVEPOINT negative_fetch');failed('FETCH FORWARD -1 FROM native_cursor','0A000');query('ROLLBACK TO SAVEPOINT negative_fetch; CLOSE native_cursor; COMMIT')
            # Independent native clients use a per-connection option, never a server default.
            options='-c cspark.native_planning=on'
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
            assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
            cancel_path=engine_stats();assert cancel_path['executor_entries']==0 and cancel_path['custom_scan_plans']==0,cancel_path
            (root/'parameter-cancel-path.json').write_text(json.dumps(cancel_path,indent=2)+'\n')
            # An actual killed Worker is replaced while the same native PG query waits.
            os.kill(worker_process.pid,signal.SIGSTOP)
            client.socket.sendall(packet(b'Q',b'SELECT COUNT(*) AS n,AVG(amount) AS mean FROM business.orders\0'))
            deadline=time.monotonic()+3
            while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
            worker_process.kill();worker_process.wait(timeout=3)
            start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker-replacement'],'worker');worker_process=children[-1]
            rows,errors,_,_=client.read_until(b'Z');expected_mean=db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0]
            assert not errors and rows[0][0]=='1000' and math.isclose(float(rows[0][1]),expected_mean,rel_tol=1e-12),(rows,errors);empty_registry()
            # Disconnect and SIGKILL cover both proactive cleanup and lease fallback.
            def suspended():
                c=Client(sockets/'.s.PGSQL.55439');clients.append(c)
                assert not c.query('SET cspark.native_planning=on; SET cspark.batch_rows=4')[1]
                parse=b'held\0SELECT id FROM business.items\0'+struct.pack('!H',0);bind=b'held_portal\0held\0'+struct.pack('!HHH',0,0,0)
                c.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'E',b'held_portal\0'+struct.pack('!I',2))+packet(b'H'))
                rows,errors,_,kind=c.read_until(b's');assert len(rows)==2 and not errors and kind==b's';assert 'CSPARK_QUERIES 1 1' in diagnostics();return c
            disconnected=suspended();disconnected.close();empty_registry(timeout=2)
            killed=suspended();os.kill(killed.key[0],signal.SIGKILL);killed.socket.close();empty_registry(timeout=6)
            deadline=time.monotonic()+10
            while True:
                try:replacement=Client(sockets/'.s.PGSQL.55439');break
                except (OSError,RuntimeError):assert time.monotonic()<deadline;time.sleep(.05)
            client=replacement;clients.append(client);query('SET cspark.native_planning=on');assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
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
            query('SET cspark.native_planning=on')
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
                for args,wanted in [('0,1',[['1'],['1'],['1']]),('1,1',[['1'],['1']]),('NULL,NULL',[['1'],['1'],['1'],['2'],['2'],[None]]),('0,0',[])]:
                    ties_check('EXECUTE native_ties('+args+')',wanted)
                for args,state in [('-1,-1','2201X'),('0,-1','2201W')]:
                    rows,errors,_,_=client.query('EXECUTE native_ties('+args+')');assert not rows and errors and errors[0]['C']==state,(mode,args,rows,errors)
                query('DEALLOCATE native_ties')
            query('SET plan_cache_mode=auto')
            statement=b'native_ties_describe'
            client.socket.sendall(packet(b'P',statement+b'\0SELECT id FROM business.items ORDER BY amount FETCH FIRST $1 ROWS WITH TIES\0'+struct.pack('!H',1)+struct.pack('!I',20))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,description,_=client.read_until(b'Z');assert not errors and description,(errors,description)
            query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id) ON business.items TO cspark_reader; SET ROLE cspark_reader')
            rows,errors,_,_=client.query('SELECT id FROM business.items ORDER BY amount FETCH FIRST 0 ROWS WITH TIES');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
            query('RESET ROLE; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
            (root/'native-with-ties.json').write_text(json.dumps({'queries':evidence,'generic_custom':True,'describe':True,'hidden_order_acl':True},indent=2)+'\n')
            print('PASS native WITH TIES peers/offset/parameters/correlation/Describe/ACL',root)
            return
        if args.case=='native-generators':
            query('SET cspark.native_planning=on; SET cspark.partitions=5')
            evidence=[]
            def generator_check(sql,reference=None,expected=None):
                rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
                if expected is None:expected=db.execute((reference or sql).replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
                wanted=[[None if value is None else 't' if value is True else 'f' if value is False else str(value) for value in row] for row in expected]
                assert rows==wanted,(sql,rows,wanted)
                evidence.append({'sql':sql,'rows':len(rows)})
                return desc
            for sql in [
                'SELECT * FROM generate_series(1,3)',
                'SELECT * FROM generate_series(3,1,-1)',
                'SELECT * FROM generate_series(3,1)',
                'SELECT * FROM generate_series(5,-5,-2) WITH ORDINALITY t(v,n) ORDER BY n',
                'SELECT v FROM generate_series(-3000,3000) t(v) WHERE v%997=0 ORDER BY v',
                'SELECT count(*),min(v),max(v) FROM generate_series(-3,3) t(v)',
                'SELECT v,row_number() OVER(ORDER BY v),count(*) OVER(ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM generate_series(-3,3) t(v) ORDER BY v',
                'SELECT o.user_id,s.v FROM business.orders o CROSS JOIN generate_series(1,3) s(v) WHERE o.user_id<2 ORDER BY 1,2',
                'SELECT v FROM generate_series(1,7,2) t(v) ORDER BY v DESC LIMIT 2 OFFSET 1',
                'WITH x AS MATERIALIZED(SELECT v FROM generate_series(1,3) t(v)) SELECT v FROM x UNION ALL SELECT v FROM x ORDER BY v',
                "SELECT * FROM generate_series('9223372036854775806'::bigint,'9223372036854775807'::bigint)",
                "SELECT * FROM generate_series('-9223372036854775808'::bigint,'-9223372036854775807'::bigint)",
            ]:generator_check(sql)
            for sql in [
                'SELECT * FROM generate_series(NULL::integer,3,0)',
                'SELECT * FROM generate_series(1,NULL::bigint,0)',
                'SELECT * FROM generate_series(1,3,NULL::integer)',
                'SELECT * FROM generate_series(1,3,0) LIMIT 0',
                'SELECT * FROM generate_series(1,3,0) WHERE false',
                'SELECT generate_series(1,3,0) FROM business.orders WHERE user_id<0',
                'SELECT generate_series(1,3,0) FROM business.orders LIMIT 0',
            ]:generator_check(sql,expected=[])
            generator_check('SELECT generate_series(1,3)',expected=[(1,),(2,),(3,)])
            generator_check('SELECT generate_series(1,3)+1 AS v ORDER BY v',expected=[(2,),(3,),(4,)])
            generator_check('SELECT CAST(generate_series(1,3) AS bigint) AS v ORDER BY v',expected=[(1,),(2,),(3,)])
            generator_check('SELECT generate_series(1,3) AS a,generate_series(1,3) AS b ORDER BY a',expected=[(1,1),(2,2),(3,3)])
            rows,errors,_,_=client.query('SELECT DISTINCT ON(user_id) user_id,generate_series(1,3) AS v FROM business.orders WHERE user_id<2')
            assert not errors and len(rows)==2 and {row[0] for row in rows}=={'0','1'} and all(row[1] in ('1','2','3') for row in rows),(rows,errors)
            evidence.append({'sql':'DISTINCT ON(user_id) without explicit ORDER BY','rows':len(rows),'comparison':'one expanded row per key; unspecified tie winner'})

            generator_check('SELECT count(*),generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v',expected=[(3,1),(3,2)])
            generator_check('SELECT generate_series(1,2) AS v,count(*) FROM business.orders WHERE user_id<3 GROUP BY v ORDER BY v',expected=[(1,3),(2,3)])
            generator_check('SELECT generate_series(1,2) AS v,row_number() OVER(ORDER BY user_id) FROM business.orders WHERE user_id<2 ORDER BY user_id,v',expected=[(1,1),(2,1),(1,2),(2,2)])
            generator_check('SELECT generate_series(1,2) AS v,row_number() OVER(ORDER BY generate_series(1,2)) FROM business.orders WHERE user_id=0 ORDER BY v',expected=[(1,1),(2,2)])
            generator_check('SELECT DISTINCT generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v',expected=[(1,),(2,)])
            generator_check('SELECT DISTINCT ON(user_id) user_id,generate_series(1,2) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id',expected=[(0,1),(0,2),(1,1),(1,2)])
            generator_check('SELECT generate_series(1,1000000000) FROM business.orders WHERE user_id=0 LIMIT 1',expected=[(1,)])
            for mode in ['force_custom_plan','force_generic_plan']:
                query('SET plan_cache_mode='+mode)
                query('PREPARE native_series(integer,integer,integer) AS SELECT * FROM generate_series($1,$2,$3) WITH ORDINALITY t(v,n) ORDER BY n')
                for arguments,expected in [('1,5,2',[(1,1),(3,2),(5,3)]),('5,1,-2',[(5,1),(3,2),(1,3)]),('NULL,3,0',[]),('3,1,1',[])]:
                    generator_check('EXECUTE native_series('+arguments+')',expected=expected)
                rows,errors,_,_=client.query('EXECUTE native_series(1,3,0)')
                assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(rows,errors)
                generator_check('EXECUTE native_series(1,1,1)',expected=[(1,1)])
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
            query('CREATE ROLE cspark_generator_reader; SET ROLE cspark_generator_reader; PREPARE native_series_acl AS SELECT * FROM generate_series(1,3)')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) FROM PUBLIC; SET ROLE cspark_generator_reader')
            failed('EXECUTE native_series_acl','42501');failed('SELECT * FROM generate_series(1,3) LIMIT 0','42501')
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) TO PUBLIC; SET ROLE cspark_generator_reader')
            generator_check('EXECUTE native_series_acl',expected=[(1,),(2,),(3,)])
            query('DEALLOCATE native_series_acl; RESET ROLE; DROP ROLE cspark_generator_reader')
            rows,errors,_,_=client.query('SELECT count(*) FROM (SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=0) s')
            assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(rows,errors)
            for sql in ['SELECT * FROM generate_series(1,3,0)','SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=0']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(sql,rows,errors)
            rows,errors,_,_=client.query('SELECT generate_series(1,3,0) FROM (SELECT CAST(user_id+2147483647 AS integer) AS x FROM business.orders WHERE user_id=1) s WHERE x>0')
            assert not rows and errors and 'out of range' in errors[0]['M'].lower() and 'interval cannot be 0' not in errors[0]['M'],(rows,errors)
            generator_check('SELECT 7',expected=[(7,)])
            for sql in ['SELECT generate_series(1,2),generate_series(1,3)','SELECT generate_series(1,user_id) FROM business.orders','SELECT * FROM ROWS FROM(generate_series(1,2),generate_series(1,3)) t(a,b)']:
                failed(sql,'0A000')
            (root/'native-generators-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'native streaming integer series; retained single-SRF frontend scope'},indent=2)+'\n')
            print('PASS native streaming integer series and ProjectSet phases',flush=True);return
        if args.case=='native-subqueries':
            query('SET cspark.native_planning=on; SET cspark.partitions=5')
            evidence=[]
            def subquery_check(sql,reference=None):
                rows,errors,description,_=client.query(sql);assert not errors,(sql,errors)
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
                'SELECT a.user_id,(SELECT max(b.amount) FROM business.orders b WHERE b.user_id=(SELECT max(c.user_id) FROM business.orders c WHERE c.user_id<=a.user_id)) FROM business.orders a WHERE a.user_id<4 ORDER BY 1',
                'SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders o WHERE o.user_id<2 AND EXISTS(SELECT 1 FROM business.orders z WHERE z.user_id=o.user_id)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1',
                'WITH x AS MATERIALIZED(SELECT user_id,amount FROM business.orders WHERE user_id<3) SELECT x.user_id,(SELECT count(*) FROM business.orders i WHERE i.user_id=x.user_id) FROM x ORDER BY 1',
                'SELECT o.user_id,(SELECT max(n) FROM (VALUES (1::bigint),(2::bigint),(NULL::bigint)) v(n) WHERE n<=o.user_id) FROM business.orders o WHERE o.user_id<4 ORDER BY 1',
            ]:subquery_check(sql)
            query('PREPARE native_subquery_cached(bigint) AS SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id AND i.user_id<=$1) FROM business.orders o WHERE o.user_id<3 ORDER BY 1')
            for value in ('1','2'):
                subquery_check('EXECUTE native_subquery_cached('+value+')','SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id AND i.user_id<='+value+') FROM business.orders o WHERE o.user_id<3 ORDER BY 1')
            query('PREPARE native_values_subquery_cached(bigint) AS VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<=$1)),(NULL::bigint) ORDER BY 1 NULLS LAST')
            for value in ('1','2','NULL'):
                subquery_check('EXECUTE native_values_subquery_cached('+value+')','VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<='+value+')),(NULL::bigint) ORDER BY 1 NULLS LAST')
            outcomes=[]
            for sql in [
                'VALUES (CASE WHEN true THEN 7::bigint ELSE (SELECT amount FROM business.orders WHERE user_id<2) END)',
                'VALUES (COALESCE(7::bigint,(SELECT amount FROM business.orders WHERE user_id<2)))',
                'SELECT n FROM (VALUES (7::bigint),((SELECT amount FROM business.orders WHERE user_id<2))) v(n) LIMIT 0',
                'SELECT n FROM (VALUES (7::bigint),((SELECT amount FROM business.orders WHERE user_id<2))) v(n) LIMIT 1',
            ]:
                oracle=sql.replace('business.orders','read_parquet('+literal(file)+')')
                try:db.execute(oracle).fetchall();oracle_error=None
                except duckdb.Error as failure:oracle_error=str(failure)
                if oracle_error is None:subquery_check(sql);outcomes.append({'sql':sql,'outcome':'rows'})
                else:
                    _,errors,_,_=client.query(sql);assert errors and errors[0]['C']!='0A000' and 'more than one row' in errors[0]['M'].lower(),(sql,oracle_error,errors)
                    outcomes.append({'sql':sql,'outcome':'native scalar cardinality error'})
            body='SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id) AS scalar_value,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id) AS present FROM business.orders o WHERE o.user_id<3 ORDER BY 1'
            statement=b'native_subquery_describe'
            client.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,(errors,statement_desc)
            for mode in ('force_generic_plan','force_custom_plan'):
                query('SET plan_cache_mode='+mode);portal=('subqueries_'+mode).encode()
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,portal_desc,_=client.read_until(b'Z');assert not errors and portal_desc==statement_desc and len(rows)==3,(mode,errors,rows,portal_desc,statement_desc)
            query('SET plan_cache_mode=auto')
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(user_id) ON business.orders TO cspark_reader; SET ROLE cspark_reader')
            assert query('SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id) FROM business.orders o WHERE o.user_id=1')==[['1','t']]
            _,errors,_,_=client.query('SELECT (SELECT max(i.amount) FROM business.orders i) FROM business.orders o WHERE o.user_id=1');assert errors and errors[0]['C']=='42501',errors
            query('RESET ROLE; GRANT SELECT(amount) ON business.orders TO cspark_reader; SET ROLE cspark_reader; PREPARE nested_acl AS SELECT (SELECT max(i.amount) FROM business.orders i) FROM business.orders o WHERE o.user_id=1')
            query('RESET ROLE; REVOKE SELECT(amount) ON business.orders FROM cspark_reader; SET ROLE cspark_reader')
            _,errors,_,_=client.query('EXECUTE nested_acl');assert errors and errors[0]['C']=='42501',errors
            query('RESET ROLE; DEALLOCATE nested_acl; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
            _,errors,_,_=client.query('SELECT (SELECT amount FROM business.orders WHERE user_id<2) FROM business.orders o WHERE user_id=1')
            assert errors and errors[0]['C']!='0A000' and 'more than one row' in errors[0]['M'].lower(),errors
            assert query('SELECT count(*) FROM business.orders')==[['1000']]
            physical=json.loads(query('EXPLAIN (FORMAT JSON) '+body)[0][0])[0]
            assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
            stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT cspark_execution_stats()')[0][0].split())}
            assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
            (root/'native-subqueries-acceptance.json').write_text(json.dumps({'queries':evidence,'outcomes':outcomes,'stats':stats},indent=2)+'\n')
            print('PASS native subqueries, lexical correlation, NULL/empty and cardinality',flush=True)
            return
        if args.case=='native-relations':
            query('SET cspark.native_planning=on; SET cspark.partitions=5')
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(user_id) ON business.orders TO cspark_reader; SET ROLE cspark_reader')
            assert query('SELECT user_id FROM business.orders l JOIN business.orders r USING(user_id) WHERE user_id=1')==[['1']]
            _,errors,_,_=client.query('SELECT amount FROM business.orders l NATURAL JOIN business.orders r WHERE user_id=1')
            assert errors and errors[0]['C']=='42501',errors
            query('PREPARE relation_acl AS SELECT user_id FROM business.orders l JOIN business.orders r USING(user_id) WHERE user_id=1')
            query('RESET ROLE; REVOKE SELECT(user_id) ON business.orders FROM cspark_reader; SET ROLE cspark_reader')
            _,errors,_,_=client.query('EXECUTE relation_acl');assert errors and errors[0]['C']=='42501',errors
            query('RESET ROLE; DEALLOCATE relation_acl; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
            _,errors,_,_=client.query('SELECT DISTINCT ON (user_id) user_id,amount FROM business.orders ORDER BY amount')
            assert errors and errors[0]['C']=='42P10',errors
            physical=json.loads(query('EXPLAIN (FORMAT JSON) '+body)[0][0])[0]
            assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
            stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT cspark_execution_stats()')[0][0].split())}
            assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
            (root/'native-relations-acceptance.json').write_text(json.dumps({'queries':evidence,'stats':stats},indent=2)+'\n')
            print('PASS native CROSS/USING/NATURAL/DISTINCT ON and Describe/cache',flush=True)
            return
        if args.case=='native-values':
            query('SET cspark.native_planning=on; SET cspark.partitions=5')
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
                        elif isinstance(b,(int,float,Decimal)):assert Decimal(a)==Decimal(str(b)),(sql,actual,wanted)
                        else:assert a==str(b),(sql,actual,wanted)
                offset=2;types=[]
                for _ in range(struct.unpack('!H',description[:2])[0]):
                    offset=description.index(b'\0',offset)+1
                    _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18;types.append((oid,typmod))
                evidence.append({'sql':sql,'rows':len(rows),'fields':types})
                return rows,types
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
            stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT cspark_execution_stats()')[0][0].split())}
            assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
            (root/'native-values-acceptance.json').write_text(json.dumps({'queries':evidence,'stats':stats},indent=2)+'\n')
            print('PASS native VALUES Binder types, Describe/cache and Worker execution',flush=True)
            return
        if args.case=='native-query':
            query('SET cspark.native_planning=on; SET cspark.partitions=5')
            sql='SELECT l.user_id AS "Key",r.amount AS "value" FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<100 AND (r.amount IS NOT NULL OR l.amount IS NULL)'
            expected=[[None if value is None else str(value) for value in row] for row in db.execute(sql.replace('business.orders',"read_parquet("+literal(file)+")")).fetchall()]
            rows,errors,desc,_=client.query(sql)
            assert not errors and Counter(map(tuple,rows))==Counter(map(tuple,expected)),(errors,rows[:4])
            assert desc and struct.unpack('!H',desc[:2])[0]==2 and b'Key\0' in desc and b'value\0' in desc,desc
            def assert_composition(wire):
                envelope=shlex.split(wire);assert len(envelope)==3 and envelope[:2]==['CSPARK_NATIVE_QUERY','19'],wire[:100]
                lines=envelope[2].splitlines();assert lines[0]=='CSPARK_NATIVE_COMPOSITION 11' and lines[-1]=='end',lines[:2]
                relations=[line for line in lines if line.startswith('relation ')]
                count=int(next(line.split()[1] for line in lines if line.startswith('relations ')))
                assert count==len(relations) and len({int(shlex.split(line)[1]) for line in relations})==count,relations
                blocks=[line for line in lines if line.startswith('block ')]
                tag=next(line.split() for line in lines if line.startswith('blocks '))
                assert int(tag[1])==len(blocks) and int(tag[2])==len(blocks) and blocks,(tag,blocks)
                assert len([line for line in lines if line.startswith('inputs ')])==len(blocks),blocks
                assert len([line for line in lines if line.startswith('projections ')])==len(blocks),blocks
                return lines
            wire=query("SELECT cspark_compile("+literal(sql)+")")[0][0]
            join_shape=assert_composition(wire)
            assert 'blocks 1 1' in join_shape and 'inputs 2' in join_shape and 'joins 3 3' in join_shape and 'projections 2' in join_shape,join_shape
            def native_stats():
                return {key:int(value) for key,value in (item.split('=') for item in query('SELECT cspark_execution_stats()')[0][0].split())}
            def distributed_explain(body,analyze=False,join_strategy=None):
                if join_strategy is not None:
                    assert not analyze and join_strategy=='shuffle'
                    bound=root/'native-explicit-strategy.bound'
                    bound.write_text(query('SELECT cspark_compile('+literal(body)+')')[0][0])
                    command=['--native-query',bound,'--table','orders='+str(file),'--partitions','5','--join-strategy',join_strategy]
                    for name,path in native_files.items():command.extend(['--table',name+'='+str(path)])
                    return explain_native(command)
                before=native_stats()
                document=json.loads(query('EXPLAIN (FORMAT JSON'+(', ANALYZE' if analyze else '')+') '+body)[0][0])
                properties=document[0]
                assert properties['Planning Path']=='native' and properties['Fallback'].startswith('disabled'),document
                physical=properties['Distributed Plan']
                assert physical.startswith('planning_path native\nfallback disabled') and 'worker_capabilities not_checked' in physical,physical
                after=native_stats()
                assert after['portal_starts']==before['portal_starts']+(1 if analyze else 0),(before,after)
                assert after['executor_entries']==0 and after['custom_scan_plans']==0,after
                if analyze:assert properties['Actual Rows']==len(expected),document
                return physical
            join_explain=distributed_explain(sql)
            assert join_explain.count(' native_fragment\n')==3 and 'native two-sided Hash Exchange' in join_explain,join_explain
            assert 'required_task_protocol 7' in join_explain,join_explain
            assert distributed_explain(sql,True)==join_explain
            textual='\n'.join(row[0] for row in query('EXPLAIN '+sql))
            assert 'Planning Path: native' in textual and 'Distributed Plan:' in textual and 'stage 3 native_fragment' in textual,textual
            cli_wire=root/'native-explain.bound';cli_wire.write_text(wire)
            cli_plan=explain_native(['--native-query',cli_wire,'--table','orders='+str(file),'--partitions','5'])
            assert 'stage 3 native_fragment' in cli_plan and 'native two-sided Hash Exchange' in cli_plan,cli_plan
            for relation in ['native_values','native_empty']:
                extra='SELECT l.user_id,r.amount FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id WHERE l.amount>=0 OR l.amount IS NULL'
                native_rows=query(extra)
                expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
                assert Counter(map(tuple,native_rows))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),(extra,native_rows)
            duplicate='SELECT l.user_id AS same,r.user_id AS same FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id=1'
            duplicate_rows,errors,description,_=client.query(duplicate)
            assert not errors and duplicate_rows==[['1','1']] and description.count(b'same\0')==2,(errors,description)
            query('PREPARE native_cached AS '+sql)
            assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
            query('SET cspark.native_planning=off')
            assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
            assert distributed_explain('EXECUTE native_cached')==join_explain
            query('SET cspark.native_planning=on')
            # CROSS is now admitted. Exercise this former negative through
            # read-only planning; execution/bag semantics belong to native-relations.
            cross_plan=distributed_explain('SELECT l.user_id FROM business.orders l CROSS JOIN business.orders r')
            assert 'complete Gather' in cross_plan,cross_plan
            range_join='SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id<r.user_id'
            range_join_plan=distributed_explain(range_join)
            assert 'scope 0' in range_join_plan and 'complete Gather' in range_join_plan,range_join_plan
            query('PREPARE native_parameter(bigint) AS SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.amount>$1')
            assert query('EXECUTE native_parameter(998)')==[['999']]
            assert query('EXECUTE native_parameter(NULL)')==[]
            assert Counter(map(tuple,query('EXECUTE native_parameter(997)')))==Counter([('998',),('999',)])
            expression_sql='SELECT l.user_id,l.amount+2::BIGINT AS plus,r.amount-3::BIGINT AS minus,abs(l.amount-11::BIGINT) AS magnitude,COALESCE(l.amount,99::BIGINT) AS chosen,CASE WHEN l.amount IS NULL THEN 77::BIGINT ELSE CAST(l.amount AS INTEGER) END AS branch,CAST(l.amount AS NUMERIC(18,2)) AS fixed FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<30'
            def native_expected(body,values=None):
                oracle_body=body.replace('business.orders',"read_parquet("+literal(file)+")")
                for name,path in native_files.items():oracle_body=oracle_body.replace('business.'+name,"read_parquet("+literal(path)+")")
                rows=db.execute(oracle_body,values or []).fetchall()
                return Counter(tuple(None if value is None else ('t' if value else 'f') if isinstance(value,bool) else str(value) for value in row) for row in rows)
            assert Counter(map(tuple,query(expression_sql)))==native_expected(expression_sql)
            # Exercise public scalar families through the owned native builder.
            # The oracle uses native DuckDB division and the same fixed inputs;
            # only its DOUBLE quotient permits floating-point comparison tolerance.
            scalar_text="CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' AbCxy '::TEXT END"
            scalar_date="CASE WHEN amount IS NULL THEN NULL::DATE ELSE DATE '2024-02-29' END"
            scalar_decimal="CAST(amount AS NUMERIC(18,2)) / 4::NUMERIC(18,2)"
            scalar_from=' FROM business.native_values'
            native_scalar_cases=[
                ('SELECT user_id,amount*3::BIGINT AS product,(amount-10::BIGINT) / 3::BIGINT AS quotient,amount%3::BIGINT AS remainder'+scalar_from,'integer'),
                ('SELECT user_id,CAST(CAST(amount AS DOUBLE PRECISION)/4::DOUBLE PRECISION AS NUMERIC(18,4)) AS quotient'+scalar_from,'numeric'),
                ('SELECT user_id,lower('+scalar_text+') AS lo,upper('+scalar_text+') AS hi'+scalar_from,'text'),
                ('SELECT user_id,substring('+scalar_text+' FROM 2 FOR 3) AS sub,substring('+scalar_text+' FROM 3) AS tail'+scalar_from,'text'),
                ('SELECT user_id,CAST(length('+scalar_text+') AS BIGINT) AS n,CAST(char_length('+scalar_text+') AS BIGINT) AS chars,CAST(octet_length('+scalar_text+') AS BIGINT) AS bytes'+scalar_from,'numeric'),
                ('SELECT user_id,btrim('+scalar_text+') AS trimmed,ltrim('+scalar_text+',\' A\') AS leading,rtrim('+scalar_text+',\' y\') AS trailing'+scalar_from,'text'),
                ('SELECT user_id,replace('+scalar_text+",'bC','-') AS changed,CAST(strpos("+scalar_text+",'C') AS BIGINT) AS position,reverse("+scalar_text+') AS reversed'+scalar_from,'text'),
                ('SELECT user_id,left('+scalar_text+',3) AS prefix,right('+scalar_text+',-2) AS suffix'+scalar_from,'text'),
                ('SELECT user_id,concat('+scalar_text+",NULL::TEXT,'!') AS joined,concat_ws('|',"+scalar_text+",NULL::TEXT,'!') AS separated"+scalar_from,'text'),
                ('SELECT user_id,lpad('+scalar_text+",10,'xy') AS left_pad,rpad("+scalar_text+",10,'xy') AS right_pad,repeat("+scalar_text+',2) AS repeated'+scalar_from,'text'),
                ('SELECT user_id,CAST(round('+scalar_decimal+',1) AS NUMERIC(18,2)) AS rounded,CAST(floor('+scalar_decimal+') AS NUMERIC(18,2)) AS down,CAST(ceil('+scalar_decimal+') AS NUMERIC(18,2)) AS up,CAST(trunc('+scalar_decimal+',1) AS NUMERIC(18,2)) AS truncated,CAST(sign('+scalar_decimal+') AS BIGINT) AS signum'+scalar_from,'numeric'),
                ('SELECT user_id,amount IN (1::BIGINT,2::BIGINT,NULL::BIGINT) AS member,amount NOT IN (1::BIGINT,2::BIGINT,NULL::BIGINT) AS absent,amount IS DISTINCT FROM 1::BIGINT AS distinct_value'+scalar_from,'text'),
                ('SELECT user_id,NULLIF(amount,1::BIGINT) AS nullable,greatest(amount,2::BIGINT,NULL::BIGINT) AS biggest,least(amount,2::BIGINT,NULL::BIGINT) AS smallest'+scalar_from,'numeric'),
                ('SELECT user_id,CAST(EXTRACT(DAY FROM '+scalar_date+') AS BIGINT) AS day,CAST(EXTRACT(YEAR FROM '+scalar_date+') AS BIGINT) AS year'+scalar_from,'numeric'),
                ('SELECT user_id,CASE WHEN amount IN (1::BIGINT,2::BIGINT) THEN upper(COALESCE('+scalar_text+",'empty')) ELSE lower(COALESCE("+scalar_text+",'fallback')) END AS chosen"+scalar_from,'text'),
                ('SELECT user_id,('+scalar_text+" LIKE '%bC%') AS matched,("+scalar_text+" NOT LIKE '%z%') AS unmatched"+scalar_from,'text')]
            def native_scalar_numeric_bag(rows):
                return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)
            for native_scalar_sql,native_scalar_mode in native_scalar_cases:
                native_scalar_oracle=native_scalar_sql
                native_scalar_oracle=native_scalar_oracle.replace('octet_length(', 'strlen(').replace('btrim(', 'trim(')
                native_scalar_actual,native_scalar_errors,native_scalar_desc,_=client.query(native_scalar_sql)
                assert not native_scalar_errors,(native_scalar_sql,native_scalar_errors)
                native_scalar_expected=native_expected(native_scalar_oracle)
                if native_scalar_mode=='integer':
                    unmatched=list(native_scalar_expected.elements())
                    for row in native_scalar_actual:
                        match=next((i for i,wanted in enumerate(unmatched) if all(a==b if column!=2 else (a is None and b is None) or (a is not None and b is not None and math.isclose(float(a),float(b),rel_tol=1e-12,abs_tol=1e-12)) for column,(a,b) in enumerate(zip(row,wanted)))),None)
                        assert match is not None,(native_scalar_sql,row,unmatched);unmatched.pop(match)
                    assert not unmatched,unmatched
                    at=2;oids=[]
                    for _ in range(struct.unpack_from('!H',native_scalar_desc)[0]):
                        at=native_scalar_desc.index(b'\0',at)+1;oids.append(struct.unpack_from('!I',native_scalar_desc,at+6)[0]);at+=18
                    assert oids[2]==701,oids
                elif native_scalar_mode=='numeric':
                    assert native_scalar_numeric_bag(native_scalar_actual)==native_scalar_numeric_bag(native_scalar_expected.elements()),(native_scalar_sql,native_scalar_actual,native_scalar_expected)
                else:
                    assert Counter(map(tuple,native_scalar_actual))==native_scalar_expected,(native_scalar_sql,native_scalar_actual,native_scalar_expected)
            native_scalar_parameter="SELECT upper($1) AS upper_value,substring($1 FROM $2 FOR 2) AS sub,repeat($1,$3) AS repeated,amount*$2::BIGINT AS product,amount / NULLIF($3::BIGINT,0::BIGINT) AS quotient,NULLIF($1,'') AS nullable FROM business.native_values WHERE user_id=1"
            for native_scalar_cache in ['force_generic_plan','force_custom_plan']:
                query('SET plan_cache_mode='+native_scalar_cache)
                native_scalar_name='native_scalar_'+native_scalar_cache
                query('PREPARE '+native_scalar_name+'(text,integer,integer) AS '+native_scalar_parameter)
                for native_scalar_values in [('AbC',1,2),('',2,0),(None,None,None),('xy',-1,1)]:
                    native_scalar_args=','.join('NULL' if value is None else literal(value) if isinstance(value,str) else str(value) for value in native_scalar_values)
                    native_scalar_actual=query('EXECUTE '+native_scalar_name+'('+native_scalar_args+')')
                    native_scalar_expected=native_expected(native_scalar_parameter,list(native_scalar_values))
                    unmatched=list(native_scalar_expected.elements())
                    for actual in native_scalar_actual:
                        match=next((i for i,wanted in enumerate(unmatched) if actual[:4]==list(wanted[:4]) and actual[5]==wanted[5] and ((actual[4] is None and wanted[4] is None) or (actual[4] is not None and wanted[4] is not None and math.isclose(float(actual[4]),float(wanted[4]),rel_tol=1e-12,abs_tol=1e-12)))),None)
                        assert match is not None,(native_scalar_cache,native_scalar_values,actual,unmatched);unmatched.pop(match)
                    assert not unmatched,unmatched
            query('SET plan_cache_mode=auto')
            _,native_scalar_errors,_,_=client.query('SELECT amount*9223372036854775807::BIGINT FROM business.native_values WHERE amount>1')
            assert native_scalar_errors,native_scalar_errors
            assert query('SELECT count(*) FROM business.orders')==[['1000']]
            print('PASS native public scalar families: 16 composed queries, NULL/three-valued membership, integer division, generic/custom parameter rebinding and overflow recovery',flush=True)
            single_scan='SELECT o.user_id AS "Key",COALESCE(o.amount,99::BIGINT) AS amount FROM business.orders o WHERE o.user_id<20'
            single_group='SELECT o.user_id,count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_values o GROUP BY o.user_id HAVING count(*)>0'
            single_global='SELECT count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),min(o.amount),max(o.amount),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_values o'
            single_cases=[single_scan,single_group,single_global,
                'SELECT o.user_id FROM business.native_values o GROUP BY o.user_id',
                'SELECT count(*) FROM business.native_values o GROUP BY o.user_id',
                'SELECT CASE WHEN o.user_id>0 THEN 1::BIGINT ELSE 0::BIGINT END AS g,count(*) FROM business.native_values o GROUP BY CASE WHEN o.user_id>0 THEN 1::BIGINT ELSE 0::BIGINT END HAVING count(*)>1',
                'SELECT count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_empty o',
                'SELECT o.user_id,count(*) FROM business.native_empty o GROUP BY o.user_id',
                'SELECT o.user_id,o.amount FROM business.native_empty o',
                'SELECT count(*) FROM business.orders o WHERE false',
                'SELECT o.user_id,count(*) FROM business.orders o WHERE false GROUP BY o.user_id',
                'SELECT 7::BIGINT FROM business.native_values',
                'SELECT count(*) FROM business.orders o HAVING count(*)>10000']
            # PG float output may render 30.0 as 30. Compare numeric values for
            # these all-numeric cases while retaining NULL and bag multiplicity.
            def numeric_bag(rows):
                return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)
            for body in single_cases:
                actual_rows=query(body);expected_rows=native_expected(body)
                assert numeric_bag(actual_rows)==numeric_bag(expected_rows.elements()),(body,actual_rows,expected_rows)
            single_wire=query('SELECT cspark_compile('+literal(single_scan)+')')[0][0]
            single_shape=assert_composition(single_wire)
            assert 'blocks 1 1' in single_shape and 'inputs 1' in single_shape and 'joins 1 1' in single_shape,single_shape
            for body,stages,strategy in [(single_scan,1,'single-source'),(single_group,2,'Hash Exchange / final state merge'),(single_global,2,'Gather / final state merge')]:
                physical=distributed_explain(body)
                assert physical.count(' native_fragment\n')==stages and strategy in physical,(body,physical)
            cli_wire.write_text(single_wire)
            single_cli=explain_native(['--native-query',cli_wire,'--table','orders='+str(file),'--partitions','5'])
            assert single_cli.count(' native_fragment\n')==1 and 'single-source' in single_cli,single_cli
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_single(bigint) AS SELECT o.user_id FROM business.orders o WHERE o.amount>$1')
            assert query('EXECUTE native_single(998)')==[['999']]
            assert query('EXECUTE native_single(NULL)')==[]
            single_cached_explain=distributed_explain('EXECUTE native_single(998)')
            query('SET cspark.native_planning=off')
            assert query('EXECUTE native_single(998)')==[['999']]
            assert distributed_explain('EXECUTE native_single(998)')==single_cached_explain
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            native_distinct_count='SELECT count(DISTINCT user_id) FROM business.orders'
            assert Counter(map(tuple,query(native_distinct_count)))==native_expected(native_distinct_count)
            assert_composition(query('SELECT cspark_compile('+literal(native_distinct_count)+')')[0][0])
            native_distinct_physical=distributed_explain(native_distinct_count)
            assert 'scope 3' in native_distinct_physical and 'kind 2 exchange' in native_distinct_physical,(native_distinct_count,native_distinct_physical)
            def native_ordered_expected(body,values=None):
                oracle_body=body.replace('business.orders',"read_parquet("+literal(file)+")")
                for name,path in native_files.items():oracle_body=oracle_body.replace('business.'+name,"read_parquet("+literal(path)+")")
                return [tuple(None if value is None else Decimal(str(value)) for value in row) for row in db.execute(oracle_body,values or []).fetchall()]
            order_cases=[
                'SELECT o.user_id,o.amount FROM business.native_values o ORDER BY o.user_id ASC NULLS LAST,o.amount DESC NULLS FIRST',
                'SELECT o.amount FROM business.native_values o ORDER BY o.user_id DESC NULLS FIRST,o.amount ASC NULLS LAST LIMIT 4 OFFSET 1',
                'SELECT o.user_id,o.amount FROM business.orders o ORDER BY o.user_id DESC LIMIT 7 OFFSET 3',
                sql+' ORDER BY 1 DESC LIMIT 5 OFFSET 2',
                'SELECT o.user_id,count(*) AS n FROM business.native_values o GROUP BY o.user_id ORDER BY n DESC,o.user_id NULLS LAST LIMIT 3 OFFSET 1',
                'SELECT count(*) FROM business.native_values o GROUP BY o.user_id ORDER BY o.user_id NULLS FIRST LIMIT 4',
                'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT 0',
                'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT 3 OFFSET 10000',
                'SELECT o.user_id FROM business.native_empty o ORDER BY o.user_id LIMIT 3',
                'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT NULL OFFSET NULL']
            for body in order_cases:
                actual=query(body)
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
            assert len(query('SELECT user_id FROM business.native_values LIMIT 3 OFFSET 2'))==3
            assert len(query('SELECT user_id FROM business.native_values OFFSET 4'))==2
            order_wire=query('SELECT cspark_compile('+literal(order_cases[2])+')')[0][0]
            order_shape=assert_composition(order_wire)
            assert any(line.startswith('orders ') and int(line.split()[1])>0 for line in order_shape) and any(line.startswith('slice 1 ') for line in order_shape),order_shape
            order_explain=distributed_explain(order_cases[2])
            assert 'Gather' in order_explain and order_explain.count(' native_fragment\n')==2,order_explain
            local_topn_explain=distributed_explain(sql+' ORDER BY 1 DESC LIMIT 5 OFFSET 2')
            assert 'partition-local Top-N candidates 7' in local_topn_explain and 'required_task_protocol 11' in local_topn_explain,local_topn_explain
            grouped_topn_explain=distributed_explain(order_cases[4])
            assert 'partition-local Top-N candidates 4' in grouped_topn_explain and 'required_task_protocol 11' in grouped_topn_explain,grouped_topn_explain

            cli_wire.write_text(order_wire)
            order_cli=explain_native(['--native-query',cli_wire,'--table','orders='+str(file),'--partitions','5'])
            assert order_cli.count(' native_fragment\n')==2 and 'Gather' in order_cli,order_cli
            parameter_order='SELECT o.user_id FROM business.orders o ORDER BY o.user_id DESC LIMIT $1 OFFSET $2'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_order(bigint,bigint) AS '+parameter_order)
            for limit,offset in [(3,2),(0,0),(None,998),(2,None),(3,10000)]:
                args_text=','.join('NULL' if value is None else str(value) for value in [limit,offset])
                actual=query('EXECUTE native_order('+args_text+')')
                assert [tuple(Decimal(value) for value in row) for row in actual]==native_ordered_expected(parameter_order,[limit,offset]),(limit,offset,actual)
            query('PREPARE native_order_constant(bigint) AS SELECT user_id FROM business.orders ORDER BY $1,user_id DESC LIMIT 2')
            for argument in ['0','1','NULL']:
                assert query('EXECUTE native_order_constant('+argument+')')==[['999'],['998']]
            failed('EXECUTE native_order(-1,0)','2201W')
            failed('EXECUTE native_order(1,-1)','2201X')
            query('SET cspark.native_planning=off')
            assert query('EXECUTE native_order(2,1)')==[['998'],['997']]
            assert 'Gather' in distributed_explain('EXECUTE native_order(2,1)')
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            assert query('SELECT user_id FROM business.orders ORDER BY user_id FETCH FIRST 1 ROW WITH TIES')==[['0']]
            left_from=' FROM business.native_values l LEFT JOIN business.orders r ON l.user_id=r.user_id'
            left_cases=[
                'SELECT l.user_id,l.amount,r.user_id,r.amount'+left_from,
                'SELECT l.user_id,r.amount'+left_from+' AND r.amount>10',
                'SELECT l.user_id,r.amount'+left_from+' WHERE r.amount>10',
                'SELECT l.user_id,r.amount'+left_from+' WHERE r.user_id IS NULL',
                'SELECT l.user_id,r.amount'+left_from+' AND l.amount>10 AND l.amount>r.amount',
                'SELECT r.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS DOUBLE PRECISION)'+left_from+' GROUP BY r.user_id HAVING count(*)>0',
                'SELECT l.user_id,count(*),count(r.amount)'+left_from+' GROUP BY l.user_id',
                'SELECT l.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_empty r ON l.user_id=r.user_id',
                'SELECT l.user_id,r.amount FROM business.native_empty l LEFT JOIN business.orders r ON l.user_id=r.user_id',
                'SELECT count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_empty l LEFT JOIN business.orders r ON l.user_id=r.user_id',
                'SELECT l.user_id,r.amount'+left_from+' AND false',
                'SELECT count(*),count(r.amount)'+left_from+' AND false',
                'SELECT l.user_id,r.amount'+left_from+' AND r.amount>10000']
            for body in left_cases:
                actual=query(body);expected_left=native_expected(body)
                assert numeric_bag(actual)==numeric_bag(expected_left.elements()),(body,actual,expected_left)
            left_wire=query('SELECT cspark_compile('+literal(left_cases[0])+')')[0][0]
            assert_composition(left_wire)
            assert distributed_explain(left_cases[0]).count(' native_fragment\n')==3
            left_group_explain=distributed_explain(left_cases[5])
            assert left_group_explain.count(' native_fragment\n')==4 and 'no second Exchange' not in left_group_explain,left_group_explain
            eliminated_explain=distributed_explain(left_cases[10])
            def assert_eliminated_outer(physical,ordered=False):
                lines=physical.splitlines();stage_count=2 if ordered else 1
                assert [line for line in lines if line.startswith('stage ')]==['stage '+str(i)+' native_fragment' for i in range(1,stage_count+1)],physical
                assert len([line for line in lines if line.startswith('task ')])==stage_count and lines.count('task 0')==stage_count,physical
                assert lines.count('format 2 scope 0')==stage_count and lines.count('output_port 0 layout 0 buckets 1 partition 0 key_field 0')==stage_count,physical
                assert 'native optimized outer Join child / complete-source single Task' in physical,physical
                assert [shlex.split(line)[1] for line in lines if line.startswith('source ')]==[str(native_files['native_values'])],physical
                if ordered:
                    first=lines.index('stage 1 native_fragment');second=lines.index('stage 2 native_fragment');base=lines[first:second];consumer=lines[second:]
                    assert 'global Gather / ORDER BY' in physical and 'exchange 1 output_port 0 kind 2 buckets 1 key_field 0' in base,physical
                    assert [line for line in consumer if line.startswith('read_port ')]==['read_port 2 kind 4 exchange 1'],physical
                    assert [line for line in consumer if line.startswith('producer ')]==['producer 1 0 0 0'],physical
                    assert not any(line.startswith(('source ','exchange ')) for line in consumer),physical
                else:assert not any(line.startswith(('exchange ','producer ')) for line in lines),physical
            assert_eliminated_outer(eliminated_explain)
            for body in [left_cases[0]+' ORDER BY l.user_id NULLS LAST,l.amount,r.amount LIMIT 5 OFFSET 1',
                         'SELECT r.user_id,count(*) AS n'+left_from+' GROUP BY r.user_id ORDER BY n DESC,r.user_id NULLS LAST LIMIT 3']:
                actual=query(body)
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
            left_parameter='SELECT l.user_id,r.amount FROM business.native_values l LEFT JOIN business.orders r ON l.user_id=r.user_id AND $1 ORDER BY l.user_id NULLS LAST,l.amount,r.amount'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_left(boolean) AS '+left_parameter)
            for value in ['TRUE','FALSE','NULL']:
                actual=query('EXECUTE native_left('+value+')')
                expected_left=native_ordered_expected(left_parameter,[None if value=='NULL' else value=='TRUE'])
                assert [tuple(None if cell is None else Decimal(cell) for cell in row) for row in actual]==expected_left,(value,actual)
            query('SET cspark.native_planning=off')
            assert query('EXECUTE native_left(FALSE)')
            assert_eliminated_outer(distributed_explain('EXECUTE native_left(FALSE)'),ordered=True)
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            for outer_kind in ['RIGHT','FULL']:
                outer_from=' FROM business.orders l '+outer_kind+' JOIN business.native_values r ON l.user_id=r.user_id'
                outer_cases=[
                    'SELECT l.user_id,l.amount,r.user_id,r.amount'+outer_from,
                    'SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND l.amount>10',
                    'SELECT l.user_id,r.user_id,r.amount'+outer_from+' WHERE l.amount>10',
                    'SELECT l.user_id,r.user_id'+outer_from+' WHERE l.user_id IS NULL',
                    'SELECT l.user_id,r.user_id'+outer_from+' WHERE r.user_id IS NULL',
                    'SELECT l.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS DOUBLE PRECISION)'+outer_from+' GROUP BY l.user_id',
                    'SELECT r.user_id,count(*),count(l.amount)'+outer_from+' GROUP BY r.user_id',
                    'SELECT l.user_id,r.amount FROM business.orders l '+outer_kind+' JOIN business.native_empty r ON l.user_id=r.user_id',
                    'SELECT l.user_id,r.amount FROM business.native_empty l '+outer_kind+' JOIN business.native_values r ON l.user_id=r.user_id',
                    'SELECT count(*),count(l.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_empty l '+outer_kind+' JOIN business.native_empty r ON l.user_id=r.user_id',
                    'SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND false']
                for body in outer_cases:
                    actual=query(body);expected_outer=native_expected(body)
                    assert numeric_bag(actual)==numeric_bag(expected_outer.elements()),(body,actual,expected_outer)
                outer_wire=query('SELECT cspark_compile('+literal(outer_cases[0])+')')[0][0]
                assert_composition(outer_wire)
                assert distributed_explain(outer_cases[0]).count(' native_fragment\n')==3
                outer_group_explain=distributed_explain(outer_cases[6])
                assert outer_group_explain.count(' native_fragment\n')==4 and 'no second Exchange' not in outer_group_explain,outer_group_explain
                if outer_kind=='RIGHT':
                    assert_eliminated_outer(distributed_explain(outer_cases[10]))
                for body in [outer_cases[0]+' ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.user_id NULLS FIRST,r.user_id NULLS FIRST,r.amount LIMIT 9 OFFSET 2',
                             'SELECT r.user_id,count(*) AS n'+outer_from+' GROUP BY r.user_id ORDER BY n DESC,r.user_id NULLS LAST LIMIT 4']:
                    actual=query(body)
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
                prepared_name='native_'+outer_kind.lower()
                prepared_outer='SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND $1 ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.user_id NULLS FIRST,r.user_id NULLS FIRST,r.amount LIMIT 9 OFFSET 2'
                query('SET plan_cache_mode=force_generic_plan; PREPARE '+prepared_name+'(boolean) AS '+prepared_outer)
                for argument in ['TRUE','FALSE','NULL']:
                    actual=query('EXECUTE '+prepared_name+'('+argument+')')
                    expected_outer=native_ordered_expected(prepared_outer,[None if argument=='NULL' else argument=='TRUE'])
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==expected_outer,(outer_kind,argument,actual)
                query('SET cspark.native_planning=off')
                assert query('EXECUTE '+prepared_name+'(TRUE)')
                assert 'planning_path native' in distributed_explain('EXECUTE '+prepared_name+'(FALSE)')
                query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            # Non-Hash Join domains are complete native regions, never a
            # per-file approximation or an automatic retry through the old route.
            complete_join_from=' FROM business.native_values l {kind} JOIN business.native_values r ON '
            complete_join_cases=[]
            for complete_join_kind in ['INNER','LEFT','RIGHT','FULL']:
                complete_join_base=complete_join_from.format(kind=complete_join_kind)
                complete_join_cases.extend([
                    ('SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'l.user_id<r.user_id',True),
                    ('SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'l.user_id+1::BIGINT=r.user_id',False),
                    ('SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'CAST(l.user_id AS NUMERIC(18,2))=CAST(r.user_id AS NUMERIC(18,2))',False),
                    ('SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'CAST(l.user_id AS DOUBLE PRECISION)=CAST(r.user_id AS DOUBLE PRECISION)',False),
                    ("SELECT l.user_id,l.amount,r.user_id,r.amount"+complete_join_base+
                     "CASE WHEN l.user_id<2 THEN 'low'::TEXT ELSE 'high'::TEXT END=CASE WHEN r.user_id<2 THEN 'low'::TEXT ELSE 'high'::TEXT END",'computed_hash')])
            complete_join_cases.extend([
                ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON FALSE',True),
                ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON NULL::BOOLEAN',True),
                ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_values r ON l.user_id<=r.user_id AND l.amount>10',True),
                ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_values r ON l.user_id<=r.user_id WHERE l.amount>10',True),
                ('SELECT l.user_id,r.amount FROM business.native_values l FULL JOIN business.native_empty r ON l.user_id<r.user_id',False),
                ('SELECT l.user_id,r.amount FROM business.native_empty l RIGHT JOIN business.native_values r ON l.user_id<r.user_id',False),
                ('SELECT count(*),count(l.amount),count(r.amount) FROM business.native_empty l FULL JOIN business.native_empty r ON l.user_id<r.user_id',False),
                ('SELECT a.user_id,b.amount,c.amount FROM business.native_values a JOIN business.native_values b ON a.user_id=b.user_id LEFT JOIN business.native_values c ON b.amount<c.amount',True),
                ('SELECT l.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id GROUP BY l.user_id',False)])
            for complete_join_body,complete_join_needs_gather in complete_join_cases:
                complete_join_actual=query(complete_join_body)
                complete_join_expected=native_expected(complete_join_body)
                assert numeric_bag(complete_join_actual)==numeric_bag(complete_join_expected.elements()),(complete_join_body,complete_join_actual,complete_join_expected)
                if complete_join_needs_gather=='computed_hash':
                    # This structural contract selects Shuffle explicitly;
                    # the same query's default Auto result was checked above.
                    complete_join_physical=distributed_explain(complete_join_body,join_strategy='shuffle')
                    assert complete_join_physical.count(' native_fragment\n')==3 and 'format 17 scope 2' in complete_join_physical and 'required_task_protocol 26' in complete_join_physical,(complete_join_body,complete_join_physical)
                    exchanges=[line.split() for line in complete_join_physical.splitlines() if line.startswith('exchange ')]
                    assert len(exchanges)==2 and all(line[line.index('kind')+1]=='0' and line[line.index('buckets')+1]=='5' for line in exchanges),(complete_join_body,complete_join_physical)
                    assert 'scope 8' not in complete_join_physical,(complete_join_body,complete_join_physical)
                else:
                    complete_join_physical=distributed_explain(complete_join_body)
                    if complete_join_needs_gather:
                        assert 'scope 0' in complete_join_physical and 'kind 4 exchange' in complete_join_physical,(complete_join_body,complete_join_physical)
            complete_join_ordered='SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.amount NULLS FIRST,r.user_id NULLS FIRST,r.amount NULLS FIRST LIMIT 7 OFFSET 2'
            complete_join_actual=query(complete_join_ordered)
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==native_ordered_expected(complete_join_ordered),(complete_join_ordered,complete_join_actual)
            complete_join_parameter='SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id+$1 AND $2 ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.amount NULLS FIRST,r.user_id NULLS FIRST,r.amount NULLS FIRST'
            for complete_join_cache in ['force_generic_plan','force_custom_plan']:
                complete_join_name='native_complete_'+complete_join_cache
                query('SET plan_cache_mode='+complete_join_cache+'; PREPARE '+complete_join_name+'(bigint,boolean) AS '+complete_join_parameter)
                for complete_join_offset,complete_join_enabled in [(0,True),(2,True),(None,True),(0,False),(0,None)]:
                    complete_join_arguments=('NULL' if complete_join_offset is None else str(complete_join_offset))+','+('NULL' if complete_join_enabled is None else 'TRUE' if complete_join_enabled else 'FALSE')
                    complete_join_actual=query('EXECUTE '+complete_join_name+'('+complete_join_arguments+')')
                    complete_join_expected=native_ordered_expected(complete_join_parameter,[complete_join_offset,complete_join_enabled])
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==complete_join_expected,(complete_join_cache,complete_join_arguments,complete_join_actual,complete_join_expected)
                # A forced custom plan is rebuilt on every Execute; only the
                # cached generic PlannedStmt has a retained native payload.
                if complete_join_cache=='force_generic_plan':
                    query('SET cspark.native_planning=off')
                    complete_join_actual=query('EXECUTE '+complete_join_name+'(0,TRUE)')
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==native_ordered_expected(complete_join_parameter,[0,True]),(complete_join_cache,complete_join_actual)
                    complete_join_cached_physical=distributed_explain('EXECUTE '+complete_join_name+'(0,TRUE)')
                    assert 'scope 0' in complete_join_cached_physical and ('Gather' in complete_join_cached_physical or 'kind 2 buckets 1' in complete_join_cached_physical),complete_join_cached_physical
                query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            print('PASS native complete Join regions: non-equi/computed/non-integer domains, outer NULL/duplicates/empty, ON/WHERE, aggregate/Top-N and generic/custom parameter rebinding',flush=True)
            # Each FROM leaf has its own identity, including repeated base mappings.
            multi_inner=' FROM business.native_values a JOIN business.orders b ON a.user_id=b.user_id JOIN business.native_values c ON b.user_id=c.user_id'
            multi_right_deep=' FROM business.native_values a JOIN (business.orders b JOIN business.native_values c ON b.user_id=c.user_id) ON a.user_id=b.user_id'
            multi_outer=' FROM (business.native_values a FULL JOIN business.orders b ON a.user_id=b.user_id) LEFT JOIN business.native_values c ON b.user_id=c.user_id'
            multi_right=' FROM business.native_values a RIGHT JOIN (business.orders b LEFT JOIN business.native_values c ON b.user_id=c.user_id AND c.amount>10) ON a.user_id=b.user_id'
            multi_bushy=' FROM (business.native_values a JOIN business.orders b ON a.user_id=b.user_id) JOIN (business.native_values c JOIN business.orders d ON c.user_id=d.user_id) ON b.user_id=c.user_id'
            multi_projection='SELECT a.user_id,a.amount,b.user_id,b.amount,c.user_id,c.amount'
            multi_group='SELECT c.user_id,count(*) AS n,count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0)),CAST(avg(c.amount) AS DOUBLE PRECISION)'
            multi_cases=[
                multi_projection+multi_inner,multi_projection+multi_right_deep,
                multi_projection+multi_inner+' AND a.amount<c.amount WHERE b.amount>0',
                multi_projection+multi_outer,multi_projection+multi_right,
                multi_projection+multi_outer+' WHERE c.user_id IS NULL',
                multi_projection+multi_outer+' WHERE a.user_id IS NULL',
                multi_group+multi_inner+' GROUP BY c.user_id HAVING count(*)>1',
                multi_group+multi_outer+' GROUP BY c.user_id HAVING count(*)>0',
                multi_group+multi_right+' GROUP BY c.user_id',
                multi_projection+multi_inner.replace('business.orders b','business.native_empty b'),
                multi_projection+multi_outer.replace('business.orders b','business.native_empty b'),
                multi_projection+multi_right.replace('business.native_values a','business.native_empty a'),
                'SELECT count(*),count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0))'+multi_outer.replace('business.native_values c','business.native_empty c'),
                multi_projection+multi_bushy,
                multi_projection+multi_outer+' AND false',
                multi_group+multi_outer+' AND false GROUP BY c.user_id',
                multi_projection+multi_outer+' WHERE false']
            for body in multi_cases:
                actual=query(body);expected_multi=native_expected(body)
                assert numeric_bag(actual)==numeric_bag(expected_multi.elements()),(body,actual,expected_multi)
            for body in [multi_projection+multi_inner,multi_projection+multi_bushy,multi_projection+multi_outer]:
                multi_wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
                assert_composition(multi_wire)
                multi_explain=distributed_explain(body)
                assert multi_explain.count(' native_fragment\n')>=5 and 'Hash' in multi_explain,(body,multi_explain)
            multi_ordered=[
                multi_projection+multi_inner+' ORDER BY a.user_id NULLS LAST,a.amount,b.amount,c.amount LIMIT 5 OFFSET 2',
                multi_group+multi_outer+' GROUP BY c.user_id ORDER BY n DESC,c.user_id NULLS LAST LIMIT 4 OFFSET 1',
                multi_projection+multi_bushy+' ORDER BY a.user_id,a.amount,b.amount,c.amount LIMIT 5']
            for body in multi_ordered:
                actual=query(body)
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
            multi_parameter=multi_projection+multi_outer+' AND $1 ORDER BY COALESCE(a.user_id,b.user_id,c.user_id) NULLS LAST,a.user_id NULLS FIRST,b.user_id NULLS FIRST,a.amount,b.amount,c.amount LIMIT $2 OFFSET $3'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_multi(boolean,bigint,bigint) AS '+multi_parameter)
            for values in [(True,5,2),(False,7,0),(None,7,1),(True,None,999),(True,0,0)]:
                args_text=','.join('NULL' if value is None else ('TRUE' if value else 'FALSE') if isinstance(value,bool) else str(value) for value in values)
                actual=query('EXECUTE native_multi('+args_text+')')
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(multi_parameter,list(values)),(values,actual)
            multi_cache=distributed_explain('EXECUTE native_multi(TRUE,5,2)')
            query('SET cspark.native_planning=off')
            assert distributed_explain('EXECUTE native_multi(TRUE,5,2)')==multi_cache
            assert query('EXECUTE native_multi(TRUE,5,2)')
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            # Native query scopes retain bag, dedup and local ordering boundaries.
            composition_cases=[
                'SELECT d.user_id FROM (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM business.native_values) d',
                'SELECT d.user_id,d.safe_value FROM (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS safe_value FROM business.native_values) d WHERE d.user_id>1',
                'SELECT d.x,d.y FROM (SELECT user_id AS x,amount AS y FROM business.native_values WHERE amount>0 OR amount IS NULL) d WHERE d.x<10 OR d.x IS NULL',
                'SELECT d.x,d.n,o.amount FROM (SELECT user_id AS x,count(*) AS n FROM business.native_values GROUP BY user_id HAVING count(*)>1) d LEFT JOIN business.orders o ON d.x=o.user_id',
                'SELECT d.user_id,o.amount FROM (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 4 OFFSET 1) d JOIN business.orders o ON d.user_id=o.user_id',
                'SELECT DISTINCT user_id FROM business.native_values',
                'SELECT DISTINCT user_id,amount FROM business.native_values',
                'SELECT DISTINCT a.user_id,b.amount FROM business.native_values a LEFT JOIN business.orders b ON a.user_id=b.user_id',
                'SELECT DISTINCT d.user_id FROM (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 5 OFFSET 1) d',
                'SELECT user_id AS x FROM business.native_values UNION ALL SELECT user_id AS y FROM business.native_values',
                'SELECT user_id FROM business.native_values UNION ALL SELECT NULL::BIGINT',
                'SELECT user_id FROM business.native_values UNION SELECT 1::BIGINT UNION SELECT NULL::BIGINT',
                'SELECT user_id AS x FROM business.native_values UNION SELECT user_id AS y FROM business.native_values',
                'SELECT user_id FROM business.native_empty UNION ALL SELECT user_id FROM business.native_values',
                'SELECT user_id FROM business.native_values UNION SELECT user_id FROM business.native_empty',
                'SELECT user_id FROM business.native_empty UNION SELECT user_id FROM business.native_empty',
                'SELECT CAST(user_id AS BIGINT) AS x FROM business.native_values UNION ALL SELECT CAST(user_id AS INTEGER) FROM business.orders WHERE user_id<3',
                'SELECT u.x,count(*),CAST(sum(u.y) AS NUMERIC(38,0)) FROM (SELECT user_id AS x,amount AS y FROM business.native_values UNION ALL SELECT user_id,amount FROM business.native_values) u GROUP BY u.x HAVING count(*)>1',
                'SELECT u.x,o.amount FROM (SELECT user_id AS x FROM business.native_values UNION SELECT user_id FROM business.native_empty) u LEFT JOIN business.orders o ON u.x=o.user_id',
                '(SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3) UNION ALL (SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 2)',
                'WITH x AS (SELECT user_id,amount FROM business.native_values) SELECT x.user_id,x.amount FROM x WHERE x.amount IS NULL OR x.amount>0',
                'WITH x AS NOT MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
                'WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT a.user_id,a.amount,b.amount FROM x a LEFT JOIN x b ON a.user_id=b.user_id',
                'WITH x AS MATERIALIZED (SELECT DISTINCT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
                'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3), y AS (SELECT user_id FROM x) SELECT user_id FROM y UNION SELECT user_id FROM x',
                'WITH x AS (SELECT user_id FROM business.native_values) SELECT d.user_id FROM (WITH x AS (SELECT user_id FROM business.orders WHERE user_id<3) SELECT user_id FROM x) d UNION ALL SELECT user_id FROM x']
            for body in composition_cases:
                actual=query(body);expected_composition=native_expected(body)
                assert numeric_bag(actual)==numeric_bag(expected_composition.elements()),(body,actual,expected_composition)
                composition_wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
                assert_composition(composition_wire)
            composition_ordered=[
                'SELECT DISTINCT user_id,amount FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 6 OFFSET 1',
                'SELECT user_id AS x FROM business.native_values UNION SELECT user_id FROM business.orders WHERE user_id<4 ORDER BY x NULLS LAST LIMIT 5 OFFSET 1',
                'SELECT u.x FROM ((SELECT user_id AS x FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3) UNION ALL (SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 2)) u ORDER BY u.x NULLS LAST',
                'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 4) SELECT user_id FROM x UNION ALL SELECT user_id FROM x ORDER BY user_id NULLS LAST LIMIT 5 OFFSET 1']
            for body in composition_ordered:
                actual=query(body)
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
                assert 'planning_path native' in distributed_explain(body)
            # Non-UNION set operators own complete tuple/bag domains. The
            # native engine retains NULL-safe equality and ALL multiplicities.
            native_set_cases=[]
            for native_set_op in ['INTERSECT','INTERSECT ALL','EXCEPT','EXCEPT ALL']:
                native_set_cases.extend([
                    ('SELECT user_id,amount FROM business.native_values '+native_set_op+' SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
                    ('SELECT user_id,amount FROM business.native_empty '+native_set_op+' SELECT user_id,amount FROM business.native_values',False),
                    ('SELECT user_id,amount FROM business.native_values '+native_set_op+' SELECT user_id,amount FROM business.native_empty',False),
                    ('SELECT user_id,amount FROM business.native_empty '+native_set_op+' SELECT user_id,amount FROM business.native_empty',False)])
            native_set_cases.extend([
                ('(SELECT user_id FROM business.native_values INTERSECT ALL SELECT user_id FROM business.orders WHERE user_id<4) UNION ALL SELECT NULL::BIGINT',True),
                ('WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT user_id,amount FROM x EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
                ('SELECT d.user_id,count(*),CAST(sum(d.amount) AS NUMERIC(38,0)) FROM (SELECT user_id,amount FROM business.native_values EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4) d GROUP BY d.user_id',True),
                ('SELECT d.user_id,o.amount FROM (SELECT user_id FROM business.native_values INTERSECT SELECT user_id FROM business.orders WHERE user_id<4) d LEFT JOIN business.orders o ON d.user_id=o.user_id',True),
                ('SELECT CAST(user_id AS BIGINT) AS x FROM business.native_values EXCEPT ALL SELECT CAST(user_id AS INTEGER) FROM business.orders WHERE user_id<3',True)])
            for native_set_sql,native_set_expected_graph in native_set_cases:
                native_set_rows=query(native_set_sql)
                native_set_expected=native_expected(native_set_sql)
                assert numeric_bag(native_set_rows)==numeric_bag(native_set_expected.elements()),(native_set_sql,native_set_rows,native_set_expected)
                native_set_wire=query('SELECT cspark_compile('+literal(native_set_sql)+')')[0][0]
                assert_composition(native_set_wire)
                native_set_plan=distributed_explain(native_set_sql)
                if native_set_expected_graph:
                    assert 'required_task_protocol 18' in native_set_plan and 'scope 0' in native_set_plan,(native_set_sql,native_set_plan)
            native_set_ordered='SELECT user_id,amount FROM business.native_values EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4 ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 5 OFFSET 1'
            native_set_ordered_rows=query(native_set_ordered)
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in native_set_ordered_rows]==native_ordered_expected(native_set_ordered),(native_set_ordered,native_set_ordered_rows)
            native_set_parameter='SELECT user_id,amount FROM business.native_values WHERE user_id<=$1 OR user_id IS NULL EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4 AND $2 ORDER BY user_id NULLS LAST,amount NULLS FIRST'
            for native_set_cache in ['force_generic_plan','force_custom_plan']:
                native_set_name='native_set_'+native_set_cache
                query('SET cspark.native_planning=on; SET plan_cache_mode='+native_set_cache+'; PREPARE '+native_set_name+'(bigint,boolean) AS '+native_set_parameter)
                for native_set_limit,native_set_enabled in [(2,True),(4,True),(None,True),(2,False),(2,None)]:
                    native_set_args=('NULL' if native_set_limit is None else str(native_set_limit))+','+('NULL' if native_set_enabled is None else 'TRUE' if native_set_enabled else 'FALSE')
                    native_set_rows=query('EXECUTE '+native_set_name+'('+native_set_args+')')
                    native_set_expected=native_ordered_expected(native_set_parameter,[native_set_limit,native_set_enabled])
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in native_set_rows]==native_set_expected,(native_set_cache,native_set_args,native_set_rows,native_set_expected)
                if native_set_cache=='force_generic_plan':
                    query('SET cspark.native_planning=off')
                    native_set_rows=query('EXECUTE '+native_set_name+'(2,TRUE)')
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in native_set_rows]==native_ordered_expected(native_set_parameter,[2,True]),native_set_rows
                    assert 'planning_path native' in distributed_explain('EXECUTE '+native_set_name+'(2,TRUE)')
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            print('PASS native INTERSECT/EXCEPT DISTINCT/ALL: complete tuples, duplicate counts, NULL/empty domains, nested consumers and cached parameter rebinding',flush=True)
            # Distributed set operations retain complete key groups without a central merge.
            distributed_sets=[
                ('SELECT DISTINCT user_id FROM business.native_values',True),
                ('SELECT DISTINCT user_id,amount FROM business.native_values',True),
                ("SELECT DISTINCT CASE WHEN user_id IS NULL THEN NULL::TEXT WHEN user_id<3 THEN 'a'::TEXT ELSE '你好'::TEXT END AS k FROM business.native_values",False),
                ('SELECT DISTINCT CAST(amount AS NUMERIC(18,2)) AS k FROM business.native_values',True),
                ('SELECT DISTINCT CAST(user_id AS DOUBLE PRECISION) AS k FROM business.native_values',True),
                ('SELECT user_id,amount FROM business.native_values UNION SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
                ('SELECT DISTINCT u.user_id,u.amount FROM (SELECT user_id,amount FROM business.native_values UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<4) u',True)]
            for body,numeric in distributed_sets:
                actual=query(body);expected_sets=native_expected(body)
                assert (numeric_bag(actual)==numeric_bag(expected_sets.elements()) if numeric else Counter(map(tuple,actual))==expected_sets),(body,actual)
                distributed=distributed_explain(body)
                assert 'bucket-local complete tuple deduplication' in distributed and 'required_task_protocol 13' in distributed,(body,distributed)
                assert all(line.split()[line.split().index('kind')+1]!='2' for line in distributed.splitlines() if line.startswith('exchange ')),(body,distributed)
            distributed_union='SELECT user_id,amount FROM business.native_values UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<4'
            assert numeric_bag(query(distributed_union))==numeric_bag(native_expected(distributed_union).elements())
            union_plan=distributed_explain(distributed_union)
            assert 'narrow branch partitions / no Gather' in union_plan and 'dependency_group ' in union_plan,union_plan
            assert all(line.split()[line.split().index('kind')+1]!='2' for line in union_plan.splitlines() if line.startswith('exchange ')),union_plan
            distributed_shared='WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x WHERE user_id<3 UNION ALL SELECT user_id FROM x WHERE user_id>=2 OR user_id IS NULL'
            assert numeric_bag(query(distributed_shared))==numeric_bag(native_expected(distributed_shared).elements())
            shared_plan=distributed_explain(distributed_shared);shared_users={};consumer_stage=None
            for line in shared_plan.splitlines():
                if line.startswith('stage '):consumer_stage=int(line.split()[1])
                if line.startswith('producer '):shared_users.setdefault(int(line.split()[1]),set()).add(consumer_stage)
            assert any(len(users)>=2 for users in shared_users.values()),shared_plan
            assert 'native materialized CTE region / complete Gather' not in shared_plan,shared_plan
            fallible_shared='WITH x AS MATERIALIZED (SELECT CASE WHEN amount>8192 THEN abs(0::BIGINT-amount-9223372036854767615::BIGINT) ELSE amount END AS v FROM business.native_hot) (SELECT v FROM x LIMIT 1) UNION ALL (SELECT v FROM x LIMIT 1)'
            # Direct CTE producer prefetch can race LIMIT cancellation. Retain
            # the exact LIMIT graph as an Explain-only boundary check; require
            # deterministic runtime failure only when all producer rows are demanded.
            fallible_plan=distributed_explain(fallible_shared)
            assert 'materialized CTE region / complete Gather' in fallible_plan,fallible_plan
            demanded_shared=fallible_shared.replace(' LIMIT 1','')
            demanded_rows,demanded_errors,_,_=client.query(demanded_shared)
            assert demanded_errors and not demanded_rows and 'Overflow' in demanded_errors[0]['M'],(demanded_rows,demanded_errors)
            demanded_oracle_error=None
            try:native_expected(demanded_shared)
            except duckdb.OutOfRangeException as error:demanded_oracle_error=str(error)
            assert demanded_oracle_error and 'Overflow' in demanded_oracle_error,demanded_oracle_error
            pruned_shared='WITH x AS MATERIALIZED (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x'
            assert numeric_bag(query(pruned_shared))==numeric_bag(native_expected(pruned_shared).elements())
            composition_parameter='WITH x AS MATERIALIZED (SELECT user_id FROM business.orders WHERE user_id<$1) SELECT DISTINCT u.user_id FROM (SELECT user_id FROM x UNION ALL SELECT user_id FROM x) u ORDER BY u.user_id NULLS LAST LIMIT $2 OFFSET $3'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_composition(bigint,bigint,bigint) AS '+composition_parameter)
            for values in [(6,3,1),(0,5,0),(None,3,0),(6,None,999),(6,0,0)]:
                args_text=','.join('NULL' if value is None else str(value) for value in values)
                actual=query('EXECUTE native_composition('+args_text+')')
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(composition_parameter,list(values)),(values,actual)
            composition_cache=distributed_explain('EXECUTE native_composition(6,3,1)')
            query('SET cspark.native_planning=off')
            assert distributed_explain('EXECUTE native_composition(6,3,1)')==composition_cache
            assert query('EXECUTE native_composition(6,3,1)')==[['1'],['2'],['3']]
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            # Ranking peers use an exact peer key. ROW_NUMBER and ROWS frames
            # add a unique tie-breaker so distribution cannot change row identity.
            window_order=' ORDER BY user_id NULLS LAST,amount NULLS FIRST'
            window_rows='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)'
            window_cases=[
                ('SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM business.native_values',True),
                ('SELECT user_id,amount,rank() OVER (ORDER BY user_id NULLS FIRST) AS n FROM business.native_values',False),
                ('SELECT user_id,amount,dense_rank() OVER (ORDER BY user_id DESC NULLS LAST) AS n FROM business.native_values',False),
                ('SELECT user_id,amount,rank() OVER (PARTITION BY user_id ORDER BY amount ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.native_values',True),
                ('SELECT user_id,amount,count(*) OVER (PARTITION BY user_id) AS n FROM business.native_values',True),
                ('SELECT user_id,amount,count(amount) OVER '+window_rows+' AS n,min(amount) OVER '+window_rows+' AS lo,max(amount) OVER '+window_rows+' AS hi,CAST(sum(amount) OVER '+window_rows+' AS NUMERIC(38,0)) AS total,CAST(avg(amount) OVER '+window_rows+' AS DOUBLE PRECISION) AS mean FROM business.native_values',True),
                ('SELECT user_id,amount,CAST(sum(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS NUMERIC(38,0)) AS total FROM business.native_values',True),
                ('SELECT user_id,amount,CAST(sum(amount) OVER (PARTITION BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS NUMERIC(38,0)) AS total FROM business.native_values',True),
                ('SELECT user_id,amount,count(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM business.native_values',True),
                ('SELECT user_id,amount,min(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS n FROM business.native_values',True),
                ('SELECT user_id,amount,max(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM business.native_values',True),
                ('SELECT user_id,amount,row_number() OVER (ORDER BY user_id NULLS LAST,amount NULLS FIRST) AS n FROM business.native_values',False),
                ('SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n,dense_rank() OVER (PARTITION BY amount ORDER BY user_id NULLS FIRST) AS r FROM business.native_values',True),
                ('SELECT l.user_id,r.amount,row_number() OVER (PARTITION BY r.user_id ORDER BY l.user_id,r.amount NULLS FIRST) AS n FROM business.orders l JOIN business.native_values r ON l.user_id=r.user_id WHERE l.user_id<3',True),
                ('SELECT d.user_id,d.n,row_number() OVER (ORDER BY d.n DESC,d.user_id NULLS LAST) AS r FROM (SELECT user_id,count(*) AS n FROM business.native_values GROUP BY user_id) d',False),
                ('WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM x UNION ALL SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM x',True),
                ('WITH x AS MATERIALIZED (SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM business.native_values) SELECT user_id,amount,n FROM x UNION ALL SELECT user_id,amount,n FROM x',False),
                ('SELECT user_id,amount,row_number() OVER w AS n FROM business.native_values WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS FIRST)',True),
                ('SELECT user_id,row_number() OVER (PARTITION BY user_id ORDER BY amount) AS n FROM business.native_empty',True),
                ('SELECT min(n),max(n),count(*) FROM (SELECT row_number() OVER (PARTITION BY user_id ORDER BY amount) AS n FROM business.native_hot WHERE amount<3000) d',False)]
            for body,partitioned in window_cases:
                actual=query(body);expected_window=native_expected(body)
                assert numeric_bag(actual)==numeric_bag(expected_window.elements()),(body,actual,expected_window)
                wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
                assert_composition(wire)
                planned=distributed_explain(body)
                assert 'required_task_protocol 14' in planned,(body,planned)
                if partitioned:assert 'format 8 scope 7' in planned,(body,planned)
            frame_cases=[
                'SELECT user_id,amount,count(*) OVER (ORDER BY user_id NULLS FIRST) AS n FROM business.native_values',
                'SELECT user_id,amount,min(amount) OVER (ORDER BY user_id DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM business.native_values',
                'SELECT user_id,amount,count(*) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM business.native_values',
                'SELECT user_id,amount,count(*) OVER (ORDER BY user_id GROUPS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS n,min(amount) OVER (ORDER BY user_id GROUPS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS lo FROM business.native_values',
                'SELECT user_id,amount,percent_rank() OVER (ORDER BY user_id NULLS FIRST) AS p,cume_dist() OVER (ORDER BY user_id NULLS FIRST) AS c FROM business.native_values',
                'SELECT user_id,amount,percent_rank() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS p,cume_dist() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS c FROM business.native_values',
                'SELECT user_id,amount,percent_rank() OVER () AS p,cume_dist() OVER () AS c FROM business.native_values',
                'SELECT user_id,amount,percent_rank() OVER (ORDER BY user_id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS p,cume_dist() OVER (ORDER BY user_id ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) AS c FROM business.native_values',
                'SELECT user_id,n FROM (SELECT user_id,count(*) OVER (ORDER BY user_id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n FROM business.native_values) d WHERE n>1 ORDER BY n,user_id NULLS LAST LIMIT 4']
            for unit in ['ROWS','RANGE','GROUPS']:
                for exclusion in ['CURRENT ROW','GROUP','TIES','NO OTHERS']:
                    frame='(ORDER BY user_id NULLS FIRST '+unit+' BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE '+exclusion+')'
                    frame_cases.append('SELECT user_id,amount,count(*) OVER '+frame+' AS n,min(amount) OVER '+frame+' AS lo FROM business.native_values')
            for body in frame_cases:
                actual=query(body);expected_frame=native_expected(body)
                assert numeric_bag(actual)==numeric_bag(expected_frame.elements()),(body,actual,expected_frame)
                wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
                planned=distributed_explain(body)
                if 'ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE NO OTHERS' in body:
                    assert_composition(wire)
                    assert 'required_task_protocol 14' in planned,(body,planned)
                else:
                    assert_composition(wire)
                    assert 'required_task_protocol 15' in planned,(body,planned)
            def native_frame_boundaries(statement,body):
                records=[]
                for arguments in ['NULL,1,5','1,NULL,5','-1,1,5','1,-1,5']:
                    reference=body
                    for index,value in enumerate(arguments.split(','),1):reference=reference.replace('$'+str(index),'CAST('+value+' AS BIGINT)')
                    reference=reference.replace('business.orders','read_parquet('+literal(file)+')')
                    for name,path in native_files.items():reference=reference.replace('business.'+name,'read_parquet('+literal(path)+')')
                    records.append(native_baseline('EXECUTE '+statement+'('+arguments+')',reference=reference))
                (root/(statement+'-boundaries.json')).write_text(json.dumps(records,indent=2)+'\n')
            groups_parameter='SELECT user_id,amount,count(*) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST GROUPS BETWEEN $1 PRECEDING AND $2 FOLLOWING EXCLUDE TIES) AS n FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT $3'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_groups(bigint,bigint,bigint) AS '+groups_parameter)
            for values in [(0,0,5),(1,2,99),(2,1,3)]:
                arguments=','.join(str(value) for value in values)
                actual=query('EXECUTE native_groups('+arguments+')')
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(groups_parameter,list(values)),(values,actual)
            groups_cached=distributed_explain('EXECUTE native_groups(1,2,5)')
            query('SET cspark.native_planning=off')
            assert distributed_explain('EXECUTE native_groups(1,2,5)')==groups_cached
            assert numeric_bag(query('EXECUTE native_groups(1,2,5)'))==numeric_bag(native_expected(groups_parameter,[1,2,5]).elements())
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            native_frame_boundaries('native_groups',groups_parameter)
            window_filter='SELECT user_id,amount,n FROM (SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM business.native_values) d WHERE n<=1 ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 4'
            window_rank_order='SELECT user_id,amount,rank() OVER (ORDER BY user_id NULLS FIRST) AS n FROM business.native_values ORDER BY n,amount NULLS FIRST LIMIT 4 OFFSET 1'
            for body in [window_filter,window_rank_order]:
                actual=query(body)
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
            window_parameter='SELECT user_id,amount,CAST(sum(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING) AS NUMERIC(38,0)) AS total FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT $3'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_window(bigint,bigint,bigint) AS '+window_parameter)
            for values in [(1,2,5),(0,0,None),(999,999,3),(1,0,0)]:
                arguments=','.join('NULL' if value is None else str(value) for value in values)
                actual=query('EXECUTE native_window('+arguments+')')
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(window_parameter,list(values)),(values,actual)
            window_cached=distributed_explain('EXECUTE native_window(1,2,5)')
            query('SET cspark.native_planning=off')
            assert distributed_explain('EXECUTE native_window(1,2,5)')==window_cached
            assert numeric_bag(query('EXECUTE native_window(1,2,5)'))==numeric_bag(native_expected(window_parameter,[1,2,5]).elements())
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            native_frame_boundaries('native_window',window_parameter)
            for body in [
                'SELECT count(DISTINCT user_id,amount) OVER (PARTITION BY user_id) FROM business.native_values']:
                _,errors,_,_=client.query('EXPLAIN '+body)
                assert errors and errors[0]['C']=='0A000',(body,errors)
            window_acl='SELECT user_id,row_number() OVER (PARTITION BY user_id ORDER BY amount) AS n FROM business.native_values'
            query('CREATE ROLE native_window_reader; GRANT USAGE ON SCHEMA business TO native_window_reader; GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_window_acl AS '+window_acl)
            assert query('EXECUTE native_window_acl')
            query('RESET ROLE; REVOKE SELECT ON business.native_values FROM native_window_reader; SET ROLE native_window_reader')
            _,window_permission,_,_=client.query('EXECUTE native_window_acl')
            assert window_permission and window_permission[0]['C']=='42501',window_permission
            query('RESET ROLE')
            # Public aggregate descriptors retain DISTINCT/FILTER separately;
            # compare numerical kernels with tolerance, never rounded strings.
            def native_advanced_rows(rows):
                def value(item):
                    if item is None:return None
                    if item in ('t','f'):return item=='t'
                    return float(item)
                parsed=[tuple(value(item) for item in row) for row in rows]
                return sorted(parsed,key=lambda row:tuple((item is not None,0 if item is None else item) for item in row))
            def native_advanced_check(body,values=None,actual=None):
                observed=native_advanced_rows(query(body) if actual is None else actual)
                reference=native_advanced_rows(native_expected(body,values).elements())
                assert len(observed)==len(reference),(body,observed,reference)
                for left_row,right_row in zip(observed,reference):
                    assert len(left_row)==len(right_row),(body,left_row,right_row)
                    for left_value,right_value in zip(left_row,right_row):
                        if left_value is None or right_value is None:assert left_value is right_value,(body,left_row,right_row)
                        elif isinstance(left_value,bool) or isinstance(right_value,bool):assert left_value==right_value,(body,left_row,right_row)
                        else:assert (math.isnan(left_value) and math.isnan(right_value)) or math.isclose(left_value,right_value,rel_tol=1e-9,abs_tol=1e-10),(body,left_row,right_row)
            native_advanced_from=' FROM business.native_values'
            native_advanced_distinct='count(DISTINCT amount) AS n,CAST(sum(DISTINCT amount) AS BIGINT) AS total,CAST(avg(DISTINCT amount) AS DOUBLE PRECISION) AS mean'
            native_advanced_stats='stddev_pop(amount::DOUBLE PRECISION) AS sd_pop,stddev_samp(amount::DOUBLE PRECISION) AS sd_samp,var_pop(amount::DOUBLE PRECISION) AS v_pop,var_samp(amount::DOUBLE PRECISION) AS v_samp,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c_pop,covar_samp(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c_samp,corr(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS correlation,regr_avgx(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS mx,regr_avgy(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS my'
            native_advanced_cases=[
                ('SELECT '+native_advanced_distinct+native_advanced_from,True),
                ('SELECT user_id,'+native_advanced_distinct+native_advanced_from+' GROUP BY user_id',True),
                ('SELECT '+native_advanced_stats+native_advanced_from,True),
                ('SELECT var_samp(DISTINCT amount::DOUBLE PRECISION) AS v,covar_pop(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c,corr(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS r,regr_avgx(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS mx'+native_advanced_from,True),
                ('SELECT user_id,'+native_advanced_stats+native_advanced_from+' GROUP BY user_id',True),
                ('SELECT '+native_advanced_stats+' FROM business.native_empty',True),
                ('SELECT user_id,count(*) FILTER (WHERE amount>10) AS n,CAST(sum(amount) FILTER (WHERE amount>10) AS BIGINT) AS total'+native_advanced_from+' GROUP BY user_id',True),
                ('SELECT user_id,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total'+native_advanced_from+' GROUP BY user_id',True),
                ('SELECT min(DISTINCT amount) AS lo,max(DISTINCT amount) AS hi'+native_advanced_from,False),
                ('SELECT stddev_pop(amount::DOUBLE PRECISION) FILTER (WHERE user_id>0) AS spread,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE amount>10) AS paired'+native_advanced_from,True),
                ('SELECT user_id,bool_and(amount>10) AS a,bool_or(amount>10) AS o'+native_advanced_from+' GROUP BY user_id',False),
                ('SELECT user_id,bool_and(amount>10) FILTER (WHERE user_id>0) AS a,bool_or(amount>10) FILTER (WHERE user_id>0) AS o'+native_advanced_from+' GROUP BY user_id',False),
                ('SELECT user_id,CAST(stddev(amount::DOUBLE PRECISION) AS DOUBLE PRECISION) AS spread,CAST(variance(amount::DOUBLE PRECISION) AS DOUBLE PRECISION) AS variance'+native_advanced_from+' GROUP BY user_id',True),
                ('SELECT l.user_id,count(DISTINCT r.amount) AS n,CAST(avg(DISTINCT r.amount) AS DOUBLE PRECISION) AS mean FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id',True),
                ('WITH a AS MATERIALIZED (SELECT user_id,count(DISTINCT amount) AS n'+native_advanced_from+' GROUP BY user_id) SELECT user_id,n FROM a',True),
                ('SELECT count(DISTINCT amount) AS n'+native_advanced_from+' EXCEPT ALL SELECT count(DISTINCT amount) AS n FROM business.native_empty',True),
                ('SELECT user_id,count(DISTINCT amount) AS n'+native_advanced_from+' GROUP BY user_id ORDER BY n DESC,user_id NULLS LAST LIMIT 3',True)]
            for native_advanced_body,native_advanced_sensitive in native_advanced_cases:
                native_advanced_check(native_advanced_body)
                native_advanced_wire=query('SELECT cspark_compile('+literal(native_advanced_body)+')')[0][0]
                assert_composition(native_advanced_wire)
                native_advanced_physical=distributed_explain(native_advanced_body)
                # A complete deduplication/filtered relational rewrite may feed
                # a legal plain partial aggregate; network tests restore and
                # audit each actual exported call rather than SQL spelling.
                assert ' native_fragment\n' in native_advanced_physical,(native_advanced_body,native_advanced_physical)
            native_advanced_parameter='SELECT user_id,count(DISTINCT amount) FILTER (WHERE amount>$1 AND $2) AS n,CAST(avg(amount) FILTER (WHERE amount>$1 AND $2) AS DOUBLE PRECISION) AS mean'+native_advanced_from+' GROUP BY user_id'
            for native_advanced_cache in ['force_generic_plan','force_custom_plan']:
                native_advanced_name='native_advanced_'+native_advanced_cache
                query('SET plan_cache_mode='+native_advanced_cache+'; PREPARE '+native_advanced_name+'(bigint,boolean) AS '+native_advanced_parameter)
                for native_advanced_limit,native_advanced_flag in [(0,True),(10,True),(None,True),(0,False),(0,None)]:
                    native_advanced_arguments=('NULL' if native_advanced_limit is None else str(native_advanced_limit))+','+('NULL' if native_advanced_flag is None else 'TRUE' if native_advanced_flag else 'FALSE')
                    native_advanced_actual=query('EXECUTE '+native_advanced_name+'('+native_advanced_arguments+')')
                    native_advanced_check(native_advanced_parameter,[native_advanced_limit,native_advanced_flag],native_advanced_actual)
                if native_advanced_cache=='force_generic_plan':
                    query('SET cspark.native_planning=off')
                    native_advanced_check(native_advanced_parameter,[10,True],query('EXECUTE '+native_advanced_name+'(10,TRUE)'))
                query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            # Permission checks use the original aggregate OID, including its
            # cached plan dependency, rather than only the exported descriptor.
            query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_advanced_acl AS SELECT stddev_pop(amount::DOUBLE PRECISION) FROM business.native_values')
            assert query('EXECUTE native_advanced_acl')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) FROM PUBLIC; SET ROLE native_window_reader')
            _,native_advanced_permission,_,_=client.query('EXECUTE native_advanced_acl')
            assert native_advanced_permission and native_advanced_permission[0]['C']=='42501',native_advanced_permission
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) TO PUBLIC; REVOKE SELECT ON business.native_values FROM native_window_reader')
            print('PASS native aggregate descriptors: DISTINCT/FILTER/statistics, paired NULLs, empty/global/group/Join/set consumers, parameter rebinding and original aggregate ACL',flush=True)
            # Preserve grouping-set multiplicity and distinguish actual NULL
            # keys from synthetic subtotal NULLs by the public int4 bitmap.
            native_grouping_from=' FROM business.native_values'
            native_grouping_projection='user_id,GROUPING(user_id) AS mask,count(*) AS n'
            native_grouping_cases=[
                'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)',
                'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(user_id),(),())',
                'SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)',
                'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((),())',
                'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total FROM business.native_empty GROUP BY GROUPING SETS ((),())',
                'SELECT count(*) AS n FROM business.native_empty GROUP BY ()',
                'SELECT user_id,amount,GROUPING(user_id,amount) AS forward,GROUPING(amount,user_id) AS reverse,count(*) AS n'+native_grouping_from+' GROUP BY CUBE(user_id,amount)',
                'SELECT user_id,GROUPING(user_id) AS mask,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total,stddev_pop(amount::DOUBLE PRECISION) AS spread'+native_grouping_from+' GROUP BY ROLLUP(user_id) HAVING count(*)>0 ORDER BY mask,user_id NULLS LAST LIMIT 3',
                'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY user_id',
                'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id))',
                'WITH a AS MATERIALIZED (SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)) SELECT user_id,mask,n FROM a',
                'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id) EXCEPT ALL SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)',
                'SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n,row_number() OVER (ORDER BY GROUPING(user_id),user_id NULLS LAST) AS pos'+native_grouping_from+' GROUP BY ROLLUP(user_id)']
            for native_grouping_body in native_grouping_cases:
                native_advanced_check(native_grouping_body)
                native_grouping_wire=query('SELECT cspark_compile('+literal(native_grouping_body)+')')[0][0]
                assert_composition(native_grouping_wire)
                assert ' native_fragment\n' in distributed_explain(native_grouping_body),native_grouping_body
            native_grouping_parameter='SELECT user_id,GROUPING(user_id) AS mask,count(*) FILTER (WHERE amount>$1 AND $2) AS n'+native_grouping_from+' GROUP BY ROLLUP(user_id)'
            for native_grouping_cache in ['force_generic_plan','force_custom_plan']:
                native_grouping_name='native_grouping_'+native_grouping_cache
                query('SET plan_cache_mode='+native_grouping_cache+'; PREPARE '+native_grouping_name+'(bigint,boolean) AS '+native_grouping_parameter)
                for native_grouping_limit,native_grouping_flag in [(0,True),(10,True),(None,True),(0,False),(0,None)]:
                    native_grouping_arguments=('NULL' if native_grouping_limit is None else str(native_grouping_limit))+','+('NULL' if native_grouping_flag is None else 'TRUE' if native_grouping_flag else 'FALSE')
                    native_advanced_check(native_grouping_parameter,[native_grouping_limit,native_grouping_flag],query('EXECUTE '+native_grouping_name+'('+native_grouping_arguments+')'))
                query('SET plan_cache_mode=auto')
            native_grouping_statement=b'native_grouping_describe'
            native_grouping_sql='SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)'
            client.socket.sendall(packet(b'P',native_grouping_statement+b'\0'+native_grouping_sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+native_grouping_statement+b'\0')+packet(b'S'))
            _,native_grouping_errors,native_grouping_desc,_=client.read_until(b'Z')
            assert not native_grouping_errors and native_grouping_desc,native_grouping_errors
            native_grouping_oids=[];native_grouping_at=2
            for _ in range(struct.unpack_from('!H',native_grouping_desc)[0]):
                native_grouping_at=native_grouping_desc.index(b'\0',native_grouping_at)+1
                native_grouping_oids.append(struct.unpack_from('!I',native_grouping_desc,native_grouping_at+6)[0]);native_grouping_at+=18
            assert native_grouping_oids==[20,23,20],native_grouping_oids
            for native_grouping_number in range(2):
                native_grouping_portal=('native_grouping_portal_'+str(native_grouping_number)).encode()
                client.socket.sendall(packet(b'B',native_grouping_portal+b'\0'+native_grouping_statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+native_grouping_portal+b'\0')+packet(b'E',native_grouping_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                native_grouping_rows,native_grouping_errors,native_grouping_portal_desc,_=client.read_until(b'Z')
                assert not native_grouping_errors and native_grouping_portal_desc==native_grouping_desc,(native_grouping_errors,native_grouping_portal_desc)
                native_advanced_check(native_grouping_sql,actual=native_grouping_rows)
                client.socket.sendall(packet(b'C',b'P'+native_grouping_portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_grouping_acl AS '+native_grouping_sql)
            assert query('EXECUTE native_grouping_acl')
            query('RESET ROLE; REVOKE SELECT ON business.native_values FROM native_window_reader; SET ROLE native_window_reader')
            _,native_grouping_permission,_,_=client.query('EXECUTE native_grouping_acl')
            assert native_grouping_permission and native_grouping_permission[0]['C']=='42501',native_grouping_permission
            query('RESET ROLE')
            print('PASS native GROUPING SETS/ROLLUP/CUBE: NULL provenance, duplicate/empty sets, bitmap order, aggregate consumers, parameters, INTEGER Describe and cached ACL',flush=True)
            # Native window values follow pinned DuckDB evaluation, including
            # per-row NTILE arguments; historical PG demand guards are separate.
            native_values_over='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)'
            native_values_frame='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)'
            native_values_from=' FROM business.native_values'
            native_values_cases=[
                'SELECT user_id,amount,lag(amount) OVER '+native_values_over+' AS a,lead(amount,2) OVER '+native_values_over+' AS b,lag(amount,9,99::BIGINT) OVER '+native_values_over+' AS c'+native_values_from,
                'SELECT user_id,amount,lag(amount,-1,99::BIGINT) OVER '+native_values_over+' AS a,lead(amount,-2,NULL::BIGINT) OVER '+native_values_over+' AS b'+native_values_from,
                'SELECT user_id,amount,first_value(amount) OVER '+native_values_frame+' AS a,last_value(amount) OVER '+native_values_frame+' AS b,nth_value(amount,2) OVER '+native_values_frame+' AS c'+native_values_from,
                'SELECT user_id,amount,nth_value(amount,CASE WHEN amount IS NULL THEN NULL ELSE 2 END) OVER '+native_values_over+' AS n'+native_values_from,
                'SELECT user_id,amount,ntile(CASE WHEN amount IS NULL THEN NULL ELSE CAST(amount%3+1 AS INTEGER) END) OVER '+native_values_over+' AS n'+native_values_from,
                'SELECT user_id,amount,ntile(99) OVER (ORDER BY user_id NULLS LAST,amount NULLS FIRST) AS n'+native_values_from,
                'SELECT user_id,amount,first_value(amount) OVER (ORDER BY user_id NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) AS a,last_value(amount) OVER (ORDER BY user_id NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE TIES) AS b'+native_values_from,
                'SELECT user_id,amount,lag(amount,1,99::BIGINT) OVER '+native_values_over+' AS n FROM business.native_empty',
                'SELECT user_id,amount,count(*) FILTER (WHERE amount>10) OVER '+native_values_frame+' AS n,CAST(sum(amount) FILTER (WHERE amount>10) OVER '+native_values_frame+' AS BIGINT) AS total'+native_values_from,
                'SELECT user_id,amount,stddev_pop(amount::DOUBLE PRECISION) FILTER (WHERE amount>10) OVER '+native_values_over+' AS spread,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS paired'+native_values_from,
                'SELECT user_id,amount,stddev_samp(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS s,var_pop(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS p,var_samp(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS v,covar_samp(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS c,corr(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS r,regr_avgx(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS mx,regr_avgy(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS my'+native_values_from,
                'SELECT user_id,amount,bool_and(amount>10) FILTER (WHERE user_id>0) OVER '+native_values_over+' AS a,bool_or(amount>10) OVER '+native_values_over+' AS b'+native_values_from,
                'WITH q AS MATERIALIZED (SELECT user_id,amount'+native_values_from+') SELECT user_id,lag(amount,1,99::BIGINT) OVER '+native_values_over+' AS n FROM q',
                'SELECT user_id,first_value(amount) OVER '+native_values_over+' AS n'+native_values_from+' EXCEPT ALL SELECT user_id,first_value(amount) OVER '+native_values_over+' AS n FROM business.native_empty',
                'SELECT l.user_id,r.amount,lead(r.amount,1,99::BIGINT) OVER (PARTITION BY l.user_id ORDER BY l.amount,r.amount NULLS FIRST) AS n FROM business.orders l JOIN business.native_values r ON l.user_id=r.user_id WHERE l.user_id<3',
                'SELECT user_id,n,last_value(n) OVER (ORDER BY user_id NULLS LAST,n ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_n FROM (SELECT user_id,count(*) AS n'+native_values_from+' GROUP BY ROLLUP(user_id)) q']
            for native_values_body in native_values_cases:
                native_advanced_check(native_values_body)
                native_values_wire=query('SELECT cspark_compile('+literal(native_values_body)+')')[0][0]
                assert_composition(native_values_wire)
                # Optimizer-eliminated empty windows need no Task 19 feature.
                native_values_physical=distributed_explain(native_values_body)
                assert ' native_fragment\n' in native_values_physical,native_values_body
            native_values_parameter='SELECT user_id,amount,lag(amount,$1,$2) OVER '+native_values_over+' AS previous,nth_value(amount,$3) OVER '+native_values_frame+' AS nth,ntile($4) OVER '+native_values_over+' AS bucket,count(*) FILTER (WHERE $5) OVER '+native_values_frame+' AS selected'+native_values_from
            for native_values_cache in ['force_generic_plan','force_custom_plan']:
                native_values_name='native_values_'+native_values_cache
                query('SET plan_cache_mode='+native_values_cache+'; PREPARE '+native_values_name+'(integer,bigint,integer,integer,boolean) AS '+native_values_parameter)
                for native_values_args in [(1,99,1,2,True),(-1,None,2,99,False),(None,7,None,None,None),(0,-7,9,1,True)]:
                    native_values_arguments=','.join('NULL' if value is None else 'TRUE' if value is True else 'FALSE' if value is False else str(value) for value in native_values_args)
                    native_advanced_check(native_values_parameter,list(native_values_args),query('EXECUTE '+native_values_name+'('+native_values_arguments+')'))
                query('SET plan_cache_mode=auto')
            native_values_statement=b'native_window_values_describe'
            native_values_sql='SELECT user_id,ntile(2) OVER '+native_values_over+' AS bucket,lag(amount) OVER '+native_values_over+' AS previous'+native_values_from
            client.socket.sendall(packet(b'P',native_values_statement+b'\0'+native_values_sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+native_values_statement+b'\0')+packet(b'S'))
            _,native_values_errors,native_values_desc,_=client.read_until(b'Z')
            assert not native_values_errors and native_values_desc,native_values_errors
            native_values_oids=[];native_values_at=2
            for _ in range(struct.unpack_from('!H',native_values_desc)[0]):
                native_values_at=native_values_desc.index(b'\0',native_values_at)+1
                native_values_oids.append(struct.unpack_from('!I',native_values_desc,native_values_at+6)[0]);native_values_at+=18
            assert native_values_oids==[20,23,20],native_values_oids
            for native_values_number in range(2):
                native_values_portal=('native_window_values_'+str(native_values_number)).encode()
                client.socket.sendall(packet(b'B',native_values_portal+b'\0'+native_values_statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+native_values_portal+b'\0')+packet(b'E',native_values_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                native_values_rows,native_values_errors,native_values_portal_desc,_=client.read_until(b'Z')
                assert not native_values_errors and native_values_portal_desc==native_values_desc,(native_values_errors,native_values_portal_desc)
                native_advanced_check(native_values_sql,actual=native_values_rows)
                client.socket.sendall(packet(b'C',b'P'+native_values_portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            native_values_acl='SELECT lag(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) FROM business.native_values'
            query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_window_values_acl AS '+native_values_acl)
            assert query('EXECUTE native_window_values_acl')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.lag(anyelement) FROM PUBLIC; SET ROLE native_window_reader')
            _,native_values_permission,_,_=client.query('EXECUTE native_window_values_acl')
            assert native_values_permission and native_values_permission[0]['C']=='42501',native_values_permission
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC; REVOKE SELECT ON business.native_values FROM native_window_reader')
            print('PASS native window values/FILTER/statistics: DuckDB defaults and dynamic controls, peer/empty frames, consumers, cached parameters, NTILE INTEGER Describe and function ACL',flush=True)
            # Multi-COUNT is a PG compatibility signature. Its DuckDB oracle
            # uses explicit NULL exclusion plus an internal tuple for DISTINCT.
            native_count_from=' FROM business.native_values'
            native_count_valid='user_id IS NOT NULL AND amount IS NOT NULL'
            native_count_public='count(user_id,amount) AS n,count(DISTINCT user_id,amount) AS d,count(DISTINCT amount,user_id) AS reverse'
            native_count_oracle='count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount)) FILTER (WHERE '+native_count_valid+') AS d,count(DISTINCT struct_pack(a:=amount,b:=user_id)) FILTER (WHERE '+native_count_valid+') AS reverse'
            native_count_third='CASE WHEN amount=11 THEN NULL::BOOLEAN ELSE amount>10 END'
            native_count_triple='count(user_id,amount,'+native_count_third+') AS n,count(DISTINCT user_id,amount,'+native_count_third+') FILTER (WHERE amount>10) AS d'
            native_count_triple_oracle='count(*) FILTER (WHERE '+native_count_valid+' AND ('+native_count_third+') IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount,c:='+native_count_third+')) FILTER (WHERE amount>10 AND '+native_count_valid+' AND ('+native_count_third+') IS NOT NULL) AS d'
            native_count_regr='regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS n,regr_count(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS d,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE amount>10) AS selected'
            native_count_regr_oracle='count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=amount::DOUBLE PRECISION,b:=user_id::DOUBLE PRECISION)) FILTER (WHERE '+native_count_valid+') AS d,count(*) FILTER (WHERE amount>10 AND '+native_count_valid+') AS selected'
            native_count_cases=[]
            for native_count_fields,native_count_expected in [(native_count_public,native_count_oracle),(native_count_triple,native_count_triple_oracle),(native_count_regr,native_count_regr_oracle)]:
                for native_count_suffix in ['', ' GROUP BY user_id',' GROUP BY ROLLUP(user_id)']:
                    native_count_prefix='SELECT '+('user_id,' if native_count_suffix else '')
                    native_count_cases.append((native_count_prefix+native_count_fields+native_count_from+native_count_suffix,native_count_prefix+native_count_expected+native_count_from+native_count_suffix))
                native_count_cases.append(('SELECT '+native_count_fields+' FROM business.native_empty','SELECT '+native_count_expected+' FROM business.native_empty'))
            native_count_cases.extend([
                ('SELECT user_id,count(user_id,amount) FILTER (WHERE false) AS n,count(user_id,amount) FILTER (WHERE NULL::BOOLEAN) AS z'+native_count_from+' GROUP BY user_id','SELECT user_id,count(*) FILTER (WHERE false) AS n,count(*) FILTER (WHERE NULL::BOOLEAN) AS z'+native_count_from+' GROUP BY user_id'),
                ('WITH q AS MATERIALIZED (SELECT user_id,'+native_count_public+native_count_from+' GROUP BY user_id) SELECT * FROM q','WITH q AS MATERIALIZED (SELECT user_id,'+native_count_oracle+native_count_from+' GROUP BY user_id) SELECT * FROM q'),
                ('SELECT user_id,'+native_count_public+native_count_from+' GROUP BY user_id ORDER BY d DESC,user_id NULLS LAST LIMIT 3','SELECT user_id,'+native_count_oracle+native_count_from+' GROUP BY user_id ORDER BY d DESC,user_id NULLS LAST LIMIT 3'),
                ('SELECT '+native_count_public+native_count_from+' EXCEPT ALL SELECT '+native_count_public+' FROM business.native_empty','SELECT '+native_count_oracle+native_count_from+' EXCEPT ALL SELECT '+native_count_oracle+' FROM business.native_empty'),
                ('SELECT l.user_id,count(l.amount,r.amount) AS n,count(DISTINCT l.amount,r.amount) AS d FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id','SELECT l.user_id,count(*) FILTER (WHERE l.amount IS NOT NULL AND r.amount IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=l.amount,b:=r.amount)) FILTER (WHERE l.amount IS NOT NULL AND r.amount IS NOT NULL) AS d FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id')])
            for native_count_frame in ['(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)','(ORDER BY user_id NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP)']:
                native_count_cases.append(('SELECT user_id,amount,count(user_id,amount) FILTER (WHERE amount>10) OVER '+native_count_frame+' AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_count_frame+' AS r'+native_count_from,'SELECT user_id,amount,count(*) FILTER (WHERE amount>10 AND '+native_count_valid+') OVER '+native_count_frame+' AS n,count(*) FILTER (WHERE '+native_count_valid+') OVER '+native_count_frame+' AS r'+native_count_from))
            native_count_many=','.join(['user_id','amount']*50)
            native_count_cases.append(('SELECT count('+native_count_many+') AS n,count(DISTINCT '+native_count_many+') AS d'+native_count_from,'SELECT count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount)) FILTER (WHERE '+native_count_valid+') AS d'+native_count_from))
            for native_count_body,native_count_expected in native_count_cases:
                native_advanced_check(native_count_expected,actual=query(native_count_body))
                native_count_wire=query('SELECT cspark_compile('+literal(native_count_body)+')')[0][0]
                assert_composition(native_count_wire)
                # Query version identifies the owned compatibility signature;
                # actual graph features decide existing Task capabilities.
                assert ' native_fragment\n' in distributed_explain(native_count_body),native_count_body
            _,native_count_arity_error,_,_=client.query('SELECT count('+native_count_many+',user_id)'+native_count_from)
            assert native_count_arity_error and native_count_arity_error[0]['C']=='54023',native_count_arity_error
            native_count_parameter='SELECT user_id,count(user_id,amount,$1::BOOLEAN) FILTER (WHERE amount>$2) AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE $1) AS r'+native_count_from+' GROUP BY user_id'
            native_count_parameter_oracle='SELECT user_id,count(*) FILTER (WHERE '+native_count_valid+' AND $1::BOOLEAN IS NOT NULL AND amount>$2) AS n,count(*) FILTER (WHERE $1 AND '+native_count_valid+') AS r'+native_count_from+' GROUP BY user_id'
            for native_count_cache in ['force_generic_plan','force_custom_plan']:
                native_count_name='native_count_'+native_count_cache
                query('SET plan_cache_mode='+native_count_cache+'; PREPARE '+native_count_name+'(boolean,bigint) AS '+native_count_parameter)
                for native_count_flag,native_count_limit in [(True,0),(False,10),(None,0),(True,None)]:
                    native_count_args=('NULL' if native_count_flag is None else 'TRUE' if native_count_flag else 'FALSE')+','+('NULL' if native_count_limit is None else str(native_count_limit))
                    native_advanced_check(native_count_parameter_oracle,[native_count_flag,native_count_limit],query('EXECUTE '+native_count_name+'('+native_count_args+')'))
                query('SET plan_cache_mode=auto')
            native_count_statement=b'native_count_describe'
            native_count_sql='SELECT count(user_id,amount) AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS r'+native_count_from
            client.socket.sendall(packet(b'P',native_count_statement+b'\0'+native_count_sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+native_count_statement+b'\0')+packet(b'S'))
            _,native_count_errors,native_count_desc,_=client.read_until(b'Z')
            assert not native_count_errors and native_count_desc,native_count_errors
            native_count_oids=[];native_count_at=2
            for _ in range(struct.unpack_from('!H',native_count_desc)[0]):
                native_count_at=native_count_desc.index(b'\0',native_count_at)+1
                native_count_oids.append(struct.unpack_from('!I',native_count_desc,native_count_at+6)[0]);native_count_at+=18
            assert native_count_oids==[20,20],native_count_oids
            native_count_portal=b'native_count_portal'
            client.socket.sendall(packet(b'B',native_count_portal+b'\0'+native_count_statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+native_count_portal+b'\0')+packet(b'E',native_count_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            native_count_rows,native_count_errors,native_count_portal_desc,_=client.read_until(b'Z')
            assert not native_count_errors and native_count_portal_desc==native_count_desc,(native_count_errors,native_count_portal_desc)
            native_advanced_check('SELECT count(*) FILTER (WHERE '+native_count_valid+') AS n,count(*) FILTER (WHERE '+native_count_valid+') AS r'+native_count_from,actual=native_count_rows)
            client.socket.sendall(packet(b'C',b'P'+native_count_portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            for native_count_kind,native_count_signature,native_count_acl in [('multi','count("any",VARIADIC "any")','SELECT count(user_id,amount)'+native_count_from),('regr','regr_count(double precision,double precision)','SELECT regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION)'+native_count_from)]:
                native_count_acl_name='native_count_acl_'+native_count_kind
                query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE '+native_count_acl_name+' AS '+native_count_acl)
                assert query('EXECUTE '+native_count_acl_name)
                query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' FROM PUBLIC; SET ROLE native_window_reader')
                _,native_count_permission,_,_=client.query('EXECUTE '+native_count_acl_name)
                assert native_count_permission and native_count_permission[0]['C']=='42501',native_count_permission
                query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' TO PUBLIC; REVOKE SELECT ON business.native_values FROM native_window_reader')
            print('PASS native multi-COUNT 2..100 and REGR_COUNT BIGINT mapping: NULL tuples, DISTINCT/FILTER, window frames, consumers, parameters, Describe and original ACL; no billion-row capacity claim',flush=True)
            native_range_from=' FROM business.native_range_values'
            numeric_noop=[]
            for numeric_noop_sql,numeric_noop_reference in [
                ('SELECT id,CAST(n AS NUMERIC) AS n FROM business.native_range_values ORDER BY id','SELECT id,n FROM business.native_range_values ORDER BY id'),
                ('SELECT CAST(n AS NUMERIC) AS value,count(*) FROM business.native_range_values GROUP BY CAST(n AS NUMERIC) ORDER BY value NULLS FIRST','SELECT n AS value,count(*) FROM business.native_range_values GROUP BY n ORDER BY value NULLS FIRST')]:
                # PG's unspecified same-NUMERIC cast supplies no scale boundary.
                numeric_noop_reference=numeric_noop_reference.replace('business.native_range_values','read_parquet('+literal(native_files['native_range_values'])+')')
                numeric_noop.append(native_oracle(numeric_noop_sql,reference=numeric_noop_reference))
            (root/'native-unconstrained-numeric-cast.json').write_text(json.dumps(numeric_noop,indent=2)+'\n')
            native_range_cases=[]
            for native_range_order,native_range_offset in [('id','1::BIGINT'),('r','0.5::REAL'),('n','0.125::NUMERIC'),('n','0::NUMERIC'),('n','NULL::NUMERIC')]:
                for native_range_direction in ['ASC','DESC']:
                    native_range_cases.append('SELECT id,count(*) OVER (PARTITION BY g ORDER BY '+native_range_order+' '+native_range_direction+' NULLS FIRST RANGE BETWEEN '+native_range_offset+' PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n'+native_range_from)
            for native_range_key,native_range_interval in [('d',"INTERVAL '1 month'"),('t',"INTERVAL '2 hours'"),('ts',"INTERVAL '1 month 1 day'"),('tz',"INTERVAL '1 day'")]:
                for native_range_direction in ['ASC','DESC']:
                    native_range_cases.append('SELECT id,count(*) OVER (PARTITION BY g ORDER BY '+native_range_key+' '+native_range_direction+' NULLS LAST RANGE BETWEEN '+native_range_interval+' PRECEDING AND '+native_range_interval+' FOLLOWING EXCLUDE CURRENT ROW) AS n'+native_range_from)
            native_range_cases.extend([
                'SELECT user_id,CAST(sum(amount) OVER (PARTITION BY user_id ORDER BY amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS NUMERIC(38,0)) AS total FROM business.native_values',
                "SELECT id,count(*) OVER (ORDER BY ts RANGE BETWEEN (INTERVAL '1 month'+INTERVAL '2 days') PRECEDING AND CURRENT ROW) AS n"+native_range_from,
                'SELECT id,count(*) OVER (PARTITION BY g ORDER BY n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n,rank() OVER (PARTITION BY n ORDER BY id) AS r'+native_range_from,
                'SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN 2::NUMERIC FOLLOWING AND 1::NUMERIC FOLLOWING) AS n'+native_range_from,
                'WITH q AS MATERIALIZED (SELECT id,g,n'+native_range_from+') SELECT id,count(*) OVER (PARTITION BY g ORDER BY n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n FROM q',
                'SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n'+native_range_from+' EXCEPT ALL SELECT user_id,count(*) OVER (ORDER BY amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.native_empty',
                'SELECT l.id,r.id AS rid,count(*) OVER (PARTITION BY l.g ORDER BY r.n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n FROM business.native_range_values l JOIN business.native_range_values r ON l.g=r.g',
                'SELECT g,n,count(*) OVER (ORDER BY n RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS peers FROM (SELECT g,count(*) AS n'+native_range_from+' GROUP BY g) q',
                "SELECT user_id,count(*) OVER (ORDER BY amount RANGE BETWEEN NULL::BIGINT PRECEDING AND CURRENT ROW) AS n FROM business.native_empty"])
            for native_range_body in native_range_cases:
                native_advanced_check(native_range_body)
                native_range_wire=query('SELECT cspark_compile('+literal(native_range_body)+')')[0][0]
                assert_composition(native_range_wire)
                # Bound offset zero or optimized-away windows may downgrade.
                assert ' native_fragment\n' in distributed_explain(native_range_body),native_range_body
            native_range_parameter='SELECT id,count(*) OVER (PARTITION BY g ORDER BY n RANGE BETWEEN $1::NUMERIC PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n'+native_range_from
            native_range_interval_parameter='SELECT id,count(*) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN $1::INTERVAL PRECEDING AND $1::INTERVAL FOLLOWING) AS n'+native_range_from
            for native_range_cache in ['force_generic_plan','force_custom_plan']:
                native_range_name='native_range_'+native_range_cache
                query('SET plan_cache_mode='+native_range_cache+'; PREPARE '+native_range_name+'(numeric) AS '+native_range_parameter)
                for native_range_value in [None,Decimal('1.5'),Decimal('0.125'),Decimal('0')]:
                    native_range_arg='NULL' if native_range_value is None else str(native_range_value)
                    native_advanced_check(native_range_parameter,[native_range_value],query('EXECUTE '+native_range_name+'('+native_range_arg+')'))
                native_range_interval_name='native_range_interval_'+native_range_cache
                query('PREPARE '+native_range_interval_name+'(interval) AS '+native_range_interval_parameter)
                for native_range_value in [None,'1 month','2 days 03:00:00','0 seconds']:
                    native_range_arg='NULL' if native_range_value is None else literal(native_range_value)
                    native_advanced_check(native_range_interval_parameter,[native_range_value],query('EXECUTE '+native_range_interval_name+'('+native_range_arg+')'))
                query('SET plan_cache_mode=auto')
            # Check actual native consumption of negative offsets, including
            # empty/LIMIT-zero domains, instead of PG's historical frame guard.
            for native_range_suffix in ['', ' WHERE false',' LIMIT 0']:
                native_range_body='SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN -1::NUMERIC PRECEDING AND CURRENT ROW) AS n'+native_range_from+native_range_suffix
                native_range_reference_error=None
                try:native_range_expected=native_expected(native_range_body)
                except Exception as native_range_error:native_range_reference_error=str(native_range_error)
                native_range_actual,native_range_errors,_,_=client.query(native_range_body)
                if native_range_reference_error:
                    assert native_range_errors and native_range_errors[0]['C']!='0A000',(native_range_body,native_range_reference_error,native_range_errors,native_range_actual)
                else:
                    assert not native_range_errors and native_advanced_rows(native_range_actual)==native_advanced_rows(native_range_expected.elements()),(native_range_body,native_range_errors,native_range_actual)
            for native_range_infinity in ['infinity','-infinity']:
                _,native_range_errors,_,_=client.query('EXECUTE native_range_interval_force_generic_plan('+literal(native_range_infinity)+')')
                assert native_range_errors and native_range_errors[0]['C']=='0A000',native_range_errors
            native_range_statement=b'native_range_describe'
            native_range_sql='SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN $1::NUMERIC PRECEDING AND CURRENT ROW) AS n'+native_range_from
            client.socket.sendall(packet(b'P',native_range_statement+b'\0'+native_range_sql.encode()+b'\0'+struct.pack('!HI',1,1700))+packet(b'D',b'S'+native_range_statement+b'\0')+packet(b'S'))
            _,native_range_errors,native_range_desc,_=client.read_until(b'Z')
            assert not native_range_errors and native_range_desc,native_range_errors
            native_range_oids=[];native_range_at=2
            for _ in range(struct.unpack_from('!H',native_range_desc)[0]):
                native_range_at=native_range_desc.index(b'\0',native_range_at)+1
                native_range_oids.append(struct.unpack_from('!I',native_range_desc,native_range_at+6)[0]);native_range_at+=18
            assert native_range_oids==[20,20],native_range_oids
            for native_range_number,native_range_value in enumerate([None,'1.5','0.125']):
                native_range_portal=('native_range_portal_'+str(native_range_number)).encode();native_range_raw=None if native_range_value is None else native_range_value.encode()
                native_range_bind=native_range_portal+b'\0'+native_range_statement+b'\0'+struct.pack('!HH',0,1)+struct.pack('!i',-1 if native_range_raw is None else len(native_range_raw))+(native_range_raw or b'')+struct.pack('!H',0)
                client.socket.sendall(packet(b'B',native_range_bind)+packet(b'D',b'P'+native_range_portal+b'\0')+packet(b'E',native_range_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                native_range_rows,native_range_errors,native_range_portal_desc,_=client.read_until(b'Z')
                assert not native_range_errors and native_range_portal_desc==native_range_desc,(native_range_errors,native_range_portal_desc)
                native_advanced_check(native_range_sql,[None if native_range_value is None else Decimal(native_range_value)],native_range_rows)
                client.socket.sendall(packet(b'C',b'P'+native_range_portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            query('GRANT SELECT ON business.native_range_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_range_acl AS SELECT count(*) OVER (ORDER BY n RANGE BETWEEN 0.125::NUMERIC PRECEDING AND CURRENT ROW) FROM business.native_range_values')
            assert query('EXECUTE native_range_acl')
            query('RESET ROLE; REVOKE SELECT ON business.native_range_values FROM native_window_reader; SET ROLE native_window_reader')
            _,native_range_permission,_,_=client.query('EXECUTE native_range_acl')
            assert native_range_permission and native_range_permission[0]['C']=='42501',native_range_permission
            query('RESET ROLE')
            print('PASS native typed RANGE numeric/calendar offsets: NULL peers, native negative demand, scale/interval rebinding, consumers, stable Describe and ACL',flush=True)
            single_overflow='SELECT CAST(sum(o.amount) AS SMALLINT) FROM business.orders o'
            single_before=native_stats()
            _,errors,_,_=client.query(single_overflow)
            assert errors and native_stats()['portal_starts']==single_before['portal_starts']+1,errors
            assert query('SELECT count(*) FROM business.orders')==[['1000']]

            aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
            aggregate_cases=[
                'SELECT count(*),count(l.amount),min(l.amount),max(r.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from,
                'SELECT l.amount,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS NUMERIC(18,2))'+aggregate_from+' GROUP BY l.amount HAVING count(*)>0',
                'SELECT l.amount,r.amount,count(*)'+aggregate_from+' GROUP BY l.amount,r.amount HAVING count(*)>=1',
                'SELECT count(*)'+aggregate_from+' GROUP BY l.amount',
                'SELECT CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*),CAST(sum(r.amount) AS NUMERIC(38,0))'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END HAVING count(*)>1',
                'SELECT CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END AS g,l.amount IS NULL AS missing,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END,l.amount IS NULL HAVING count(*)>10',
                'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING count(*)>10000',

                'SELECT count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),min(l.amount),max(l.amount),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE false',
                'SELECT l.amount,count(*)'+aggregate_from+' WHERE false GROUP BY l.amount',
                'SELECT count(*)'+aggregate_from+' HAVING count(*)>10000',
                'SELECT count(*),count(l.amount),min(l.amount),max(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE l.amount IS NULL',
                'SELECT count(*)'+aggregate_from,
                'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING min(l.user_id)<20',
            ]
            for aggregate_sql in aggregate_cases:
                assert Counter(map(tuple,query(aggregate_sql)))==native_expected(aggregate_sql),aggregate_sql
            reuse_sql='SELECT l.user_id,count(*)'+aggregate_from+' GROUP BY l.user_id HAVING count(*)>0'
            reused=distributed_explain(reuse_sql,join_strategy='shuffle')
            assert reused.count(' native_fragment\n')==3 and 'no second Exchange' in reused and 'required_task_protocol 10' in reused,reused
            for body,strategy in [(aggregate_cases[1],'Hash Exchange / final state merge'),(aggregate_cases[0],'Gather / final state merge')]:
                physical=distributed_explain(body,join_strategy='shuffle')
                assert physical.count(' native_fragment\n')==4 and strategy in physical and 'required_task_protocol 9' in physical,physical
            source_free=distributed_explain(aggregate_cases[7])
            assert source_free.count(' native_fragment\n')==1 and 'native source-free plan / complete result' in source_free,source_free
            aggregate_wire=query('SELECT cspark_compile('+literal(aggregate_cases[0])+')')[0][0]
            aggregate_shape=assert_composition(aggregate_wire)
            assert any(line.startswith('block ') and line.split()[5]=='1' for line in aggregate_shape) and any(line.startswith('aggregates ') and int(line.split()[1])>0 for line in aggregate_shape),aggregate_shape
            for extended_join_aggregate in ['SELECT count(DISTINCT l.amount)'+aggregate_from,
                                             'SELECT count(*) FILTER (WHERE l.amount>0)'+aggregate_from]:
                assert Counter(map(tuple,query(extended_join_aggregate)))==native_expected(extended_join_aggregate),extended_join_aggregate
            native_grouping_join='SELECT l.amount,count(*)'+aggregate_from+' GROUP BY ROLLUP(l.amount)'
            assert Counter(map(tuple,query(native_grouping_join)))==native_expected(native_grouping_join),native_grouping_join
            native_plain_sum='SELECT sum(l.amount)'+aggregate_from
            sum_rows,sum_errors,sum_desc,_=client.query(native_plain_sum)
            assert not sum_errors and Counter(map(tuple,sum_rows))==native_expected(native_plain_sum),(sum_rows,sum_errors)
            at=sum_desc.index(b'\0',2)+1
            assert struct.unpack_from('!I',sum_desc,at+6)[0]==1700 and struct.unpack_from('!i',sum_desc,at+12)[0]==(38<<16)+4,sum_desc
            query('PREPARE native_aggregate_parameter(bigint) AS SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1')
            for value in [0,998,None,2]:
                sql_value='NULL' if value is None else str(value)
                expected_aggregate=native_expected('SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1',[value])
                assert Counter(map(tuple,query('EXECUTE native_aggregate_parameter('+sql_value+')')))==expected_aggregate
            grouped_parameter='SELECT CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_group_parameter(bigint) AS '+grouped_parameter)
            for value in [None,500,0,1000]:
                argument='NULL' if value is None else str(value)
                assert Counter(map(tuple,query('EXECUTE native_group_parameter('+argument+')')))==native_expected(grouped_parameter,[value])
            query('SET cspark.native_planning=off')
            assert Counter(map(tuple,query('EXECUTE native_group_parameter(500)')))==native_expected(grouped_parameter,[500])
            query('SET cspark.native_planning=on; SET plan_cache_mode=auto')
            overflow_sql='SELECT CAST(sum(l.amount) AS SMALLINT)'+aggregate_from
            overflow_before=native_stats()
            _,overflow_errors,_,_=client.query(overflow_sql);assert overflow_errors,overflow_sql
            assert native_stats()['portal_starts']==overflow_before['portal_starts']+1
            assert query('SELECT count(*)'+aggregate_from)==[['1000']]
            for relation in ['native_values','native_empty']:
                extra='SELECT r.amount,count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS NUMERIC(18,2)) FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id GROUP BY r.amount'
                expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
                assert Counter(map(tuple,query(extra)))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),extra
            print('PASS native grouped Hash Exchange and global Gather: groups, HAVING, NULL, empty and parameter rebinding',flush=True)
            parameter_sql="SELECT $1::BIGINT AS p,CAST($4 AS INTEGER) AS i,COALESCE($3,'fallback') AS txt,CASE WHEN $2 THEN l.amount+$1 ELSE COALESCE(l.amount,0)-$1 END AS computed,NOT $2 AS inverted FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<3 AND ($1 IS NULL OR l.amount>$1)"
            parameter_cases=[(0,True,'one',7),(1,False,None,8),(None,True,"空'\\value",None),(-2,None,'two',-7),(100,False,'none',9)]
            for mode in ['force_generic_plan','force_custom_plan']:
                query('SET plan_cache_mode='+mode)
                name='native_'+mode
                query('PREPARE '+name+'(bigint,boolean,text,integer) AS '+parameter_sql)
                for values in parameter_cases:
                    arguments=','.join('NULL' if value is None else 'true' if value is True else 'false' if value is False else literal(value) if isinstance(value,str) else str(value) for value in values)
                    assert Counter(map(tuple,query('EXECUTE '+name+'('+arguments+')')))==native_expected(parameter_sql,list(values)),(mode,values)
                failed("EXECUTE "+name+"('bad',true,'x',1)",'22P02')
                assert Counter(map(tuple,query('EXECUTE '+name+"(0,true,'one',7)")))==native_expected(parameter_sql,list(parameter_cases[0]))
            query('SET plan_cache_mode=auto')
            query('PREPARE native_lazy(boolean,bigint) AS SELECT CASE WHEN $1 THEN l.user_id ELSE abs($2) END AS chosen,COALESCE(l.amount,abs($2)) AS fallback FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id=1')
            assert query('EXECUTE native_lazy(true,-9223372036854775808)')==[['1','1']]
            _,errors,_,_=client.query('EXECUTE native_lazy(false,-9223372036854775808)');assert errors,errors
            assert query('EXECUTE native_lazy(false,9)')==[['9','1']]
            statement=b'native_typed'
            parse=statement+b'\0'+parameter_sql.encode()+b'\0'+struct.pack('!HIIII',4,20,16,25,23)
            client.socket.sendall(packet(b'P',parse)+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,errors
            for number,values in enumerate(parameter_cases):
                for binary_input in [False,True]:
                    portal=('native_values_'+str(number)+'_'+str(binary_input)).encode()
                    bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),4)
                    for index,value in enumerate(values):
                        raw=None
                        if value is not None:
                            if binary_input:raw=struct.pack('!q',value) if index==0 else bytes([int(value)]) if index==1 else value.encode() if index==2 else struct.pack('!i',value)
                            else:raw=('true' if value is True else 'false' if value is False else str(value)).encode()
                        bind+=struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')
                    bind+=struct.pack('!H',0)
                    client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                    values_rows,errors,portal_desc,_=client.read_until(b'Z')
                    assert not errors and portal_desc==statement_desc and Counter(map(tuple,values_rows))==native_expected(parameter_sql,list(values)),(number,binary_input,errors,values_rows)
                    client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            print('PASS native expressions and typed text/binary/NULL parameters; stable Describe and cache rebinding',flush=True)
            # Public PG values retain their declared result types across both wire
            # input formats; bound values belong to each Portal, not the template.
            import datetime as native_datetime
            import uuid as native_uuid
            native_type_oids=[1082,2950,17,1083,1114,1184,700,701,1700,20]
            native_types_sql='SELECT $1::DATE AS d,$2::UUID AS u,$3::BYTEA AS b,$4::TIME AS t,$5::TIMESTAMP AS ts,$6::TIMESTAMPTZ AS tz,$7::REAL AS f,$8::DOUBLE PRECISION AS x,CAST($9 AS NUMERIC(18,4)) AS n FROM business.orders WHERE user_id=1 AND user_id=$10'
            native_type_cases=[
                (native_datetime.date(2024,2,29),native_uuid.UUID('00112233-4455-6677-8899-aabbccddeeff'),b'\x00\xff\\A',native_datetime.time(23,59,59,123456),native_datetime.datetime(2024,2,29,12,34,56,123456),native_datetime.datetime.fromisoformat('2024-02-29T18:04:56.123456+05:30'),1.25,-2.5,Decimal('12345.6789'),1),
                (native_datetime.date(1999,12,31),native_uuid.UUID('ffffffff-0000-1111-2222-333333333333'),b'',native_datetime.time(0,0,0,1),native_datetime.datetime(1999,12,31,23,59,59,999999),native_datetime.datetime.fromisoformat('1999-12-31T18:59:59.999999-05:00'),-0.5,0.125,Decimal('-0.0100'),1),
                (None,None,None,None,None,None,None,None,None,1),
                (native_datetime.date(2000,1,1),native_uuid.UUID(int=0),b'not-returned',native_datetime.time(),native_datetime.datetime(2000,1,1),native_datetime.datetime(2000,1,1,tzinfo=native_datetime.timezone.utc),0.0,0.0,Decimal('0.0000'),0)]
            def native_numeric_binary(value):
                spelling=format(abs(value),'f');whole,_,fraction=spelling.partition('.')
                scale=len(fraction);whole=whole.zfill((len(whole)+3)//4*4);fraction=fraction.ljust((len(fraction)+3)//4*4,'0')
                digits=[int(whole[i:i+4]) for i in range(0,len(whole),4)]+[int(fraction[i:i+4]) for i in range(0,len(fraction),4)]
                weight=len(whole)//4-1
                while digits and digits[0]==0:digits.pop(0);weight-=1
                while digits and digits[-1]==0:digits.pop()
                if not digits:weight=0
                return struct.pack('!hhhh',len(digits),weight,0x4000 if value<0 else 0,scale)+b''.join(struct.pack('!h',digit) for digit in digits)
            def native_type_input(value,oid,binary_input):
                if value is None:return None
                if not binary_input:
                    return ('\\x'+value.hex() if oid==17 else str(value)).encode()
                if oid==1082:return struct.pack('!i',(value-native_datetime.date(2000,1,1)).days)
                if oid==2950:return value.bytes
                if oid==17:return value
                if oid==1083:return struct.pack('!q',((value.hour*60+value.minute)*60+value.second)*1000000+value.microsecond)
                if oid in [1114,1184]:
                    if oid==1184:value=value.astimezone(native_datetime.timezone.utc).replace(tzinfo=None)
                    delta=value-native_datetime.datetime(2000,1,1)
                    return struct.pack('!q',(delta.days*86400+delta.seconds)*1000000+delta.microseconds)
                if oid==700:return struct.pack('!f',value)
                if oid==701:return struct.pack('!d',value)
                if oid==1700:return native_numeric_binary(value)
                return struct.pack('!q',value)
            def native_type_row(row,oracle=False):
                result=[]
                for value,oid in zip(row,native_type_oids):
                    if value is None:result.append(None);continue
                    if oid==1082:value=native_datetime.date.fromisoformat(str(value))
                    elif oid==2950:value=native_uuid.UUID(str(value))
                    elif oid==17:value=bytes.fromhex(value[2:]) if isinstance(value,str) else bytes(value)
                    elif oid==1083:value=native_datetime.time.fromisoformat(str(value))
                    elif oid in [1114,1184]:
                        value=native_datetime.datetime.fromisoformat(str(value))
                        if oid==1184:
                            if oracle:
                                assert value.tzinfo is None,('oracle UTC projection is not naive',value)
                                value=value.replace(tzinfo=native_datetime.timezone.utc)
                            else:
                                assert value.tzinfo is not None,('PG TIMESTAMPTZ lost its UTC offset',value)
                                value=value.astimezone(native_datetime.timezone.utc)
                    elif oid in [700,701]:value=float(value)
                    elif oid==1700:value=Decimal(str(value))
                    result.append(value)
                return tuple(result)
            # Avoid Python-wrapper timezone dependencies: SQL resolves the instant,
            # then returns its UTC wall time as TIMESTAMP. PG remains TIMESTAMPTZ.
            native_types_oracle=native_types_sql.replace('business.orders',"read_parquet("+literal(file)+")").replace("$6::TIMESTAMPTZ AS tz","($6::TIMESTAMPTZ AT TIME ZONE 'UTC') AS tz")
            def native_type_expected(values):
                parameters=list(values)
                if parameters[5] is not None:parameters[5]=parameters[5].isoformat()
                return [native_type_row(row,oracle=True) for row in db.execute(native_types_oracle,parameters).fetchall()]
            native_types_statement=b'native_public_types'
            parse=native_types_statement+b'\0'+native_types_sql.encode()+b'\0'+struct.pack('!H',len(native_type_oids))+b''.join(struct.pack('!I',oid) for oid in native_type_oids)
            client.socket.sendall(packet(b'P',parse)+packet(b'D',b'S'+native_types_statement+b'\0')+packet(b'S'))
            _,errors,native_types_desc,_=client.read_until(b'Z');assert not errors and native_types_desc,errors
            descriptor_oids=[];at=2
            for _ in range(struct.unpack_from('!H',native_types_desc)[0]):
                at=native_types_desc.index(b'\0',at)+1;descriptor_oids.append(struct.unpack_from('!I',native_types_desc,at+6)[0]);at+=18
            assert descriptor_oids==native_type_oids[:-1],descriptor_oids
            for zone,cache_mode in [('UTC','force_generic_plan'),('Asia/Kolkata','force_custom_plan')]:
                query('SET plan_cache_mode='+cache_mode+'; SET TIME ZONE '+literal(zone))
                for number,values in enumerate(native_type_cases):
                    native_types_expected=native_type_expected(values)
                    for binary_input in [False,True]:
                        portal=('native_public_'+zone.replace('/','_')+'_'+str(number)+'_'+str(binary_input)).encode()
                        bind=portal+b'\0'+native_types_statement+b'\0'+struct.pack('!HHH',1,int(binary_input),len(values))
                        for value,oid in zip(values,native_type_oids):
                            raw=native_type_input(value,oid,binary_input);bind+=struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')
                        bind+=struct.pack('!H',0)
                        client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                        actual,errors,portal_desc,_=client.read_until(b'Z')
                        assert not errors and portal_desc==native_types_desc and [native_type_row(row) for row in actual]==native_types_expected,(zone,number,binary_input,errors,actual,native_types_expected)
                        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            query("SET plan_cache_mode=auto; SET TIME ZONE 'UTC'")
            for number,values in enumerate(native_type_cases[:3]):
                body=native_types_sql
                for index in range(len(values),0,-1):
                    value=values[index-1];oid=native_type_oids[index-1]
                    spelling='NULL' if value is None else literal('\\x'+value.hex() if oid==17 else str(value))
                    body=body.replace('$'+str(index),spelling)
                rows=query(body)
                native_types_expected=native_type_expected(values)
                assert [native_type_row(row) for row in rows]==native_types_expected,(number,rows,native_types_expected)
            print('PASS native public DATE/UUID/BYTEA/TIME/TIMESTAMP/TIMESTAMPTZ/FLOAT/DOUBLE/DECIMAL literals and 16 typed text/binary/NULL Portal bindings with stable Describe and time-zone rebinding',flush=True)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.orders TO cspark_reader')
            query('SET ROLE cspark_reader; PREPARE native_acl AS '+sql)
            assert query('EXECUTE native_acl')
            query('RESET ROLE; REVOKE SELECT ON business.orders FROM cspark_reader; SET ROLE cspark_reader')
            failed('EXECUTE native_acl','42501')
            failed('EXPLAIN EXECUTE native_acl','42501')
            failed('EXECUTE native_single(998)','42501')
            failed('EXPLAIN EXECUTE native_single(998)','42501')
            failed('EXECUTE native_left(TRUE)','42501')
            failed('EXPLAIN EXECUTE native_left(TRUE)','42501')
            failed('EXECUTE native_right(TRUE)','42501')
            failed('EXPLAIN EXECUTE native_full(TRUE)','42501')
            failed('EXECUTE native_multi(TRUE,5,2)','42501')
            failed('EXPLAIN EXECUTE native_multi(TRUE,5,2)','42501')
            failed('EXECUTE native_composition(6,3,1)','42501')
            failed('EXPLAIN EXECUTE native_composition(6,3,1)','42501')
            query('RESET ROLE; GRANT SELECT ON business.orders TO cspark_reader; SET ROLE cspark_reader')
            assert query('EXECUTE native_acl')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) FROM PUBLIC; SET ROLE cspark_reader')
            failed('EXECUTE native_acl','42501')
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) TO PUBLIC')
            query('BEGIN READ ONLY')
            parse=b'native_stmt\0'+sql.encode()+b'\0'+struct.pack('!H',0)
            bind=b'native_portal\0native_stmt\0'+struct.pack('!HHH',0,0,0)
            execute=lambda n:packet(b'E',b'native_portal\0'+struct.pack('!I',n))
            client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pnative_portal\0')+execute(2)+packet(b'H'))
            first,errors,_,terminal=client.read_until(b's');assert not errors and terminal==b's' and len(first)==2,(errors,terminal)
            client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,terminal=client.read_until(b's');assert not errors and terminal==b'C',(errors,terminal)
            client.socket.sendall(packet(b'S'));client.read_until(b'Z');query('ROLLBACK')
            assert Counter(map(tuple,first+rest))==Counter(map(tuple,expected))
            hot='SELECT l.amount,r.amount FROM business.native_hot l JOIN business.native_hot r ON l.user_id=r.user_id'
            hot_physical=distributed_explain(hot)
            assert hot_physical.count(' native_fragment')==3 and 'format 17 scope 8' in hot_physical and 'required_task_protocol 26' in hot_physical,hot_physical
            native_hot_stage=int(hot_physical.split('\nresult_stage ',1)[1].splitlines()[0])
            # The fixed small build selects Broadcast. Its one complete probe
            # partition is task zero, independent of the old hash(1) bucket.
            native_hot_bucket=0
            native_dispatch_offsets={path:path.stat().st_size for path in (root/'master').rglob('scheduling.log')}
            client.socket.sendall(packet(b'Q',hot.encode()+b'\0'))
            deadline=time.monotonic()+10
            while time.monotonic()<deadline:
                fresh=''.join(path.read_text()[native_dispatch_offsets.get(path,0):] for path in (root/'master').rglob('scheduling.log'))
                if '-stage-'+str(native_hot_stage)+'-task-'+str(native_hot_bucket)+'-' in fresh:break
                time.sleep(.005)
            else:raise AssertionError('native Join consumer was not dispatched before cancellation')
            client.cancel();_,errors,_,_=client.read_until(b'Z')
            assert errors and errors[0]['C']=='57014',errors
            assert query('SELECT 42')==[['42']]
            assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected))
            stats=dict(item.split('=') for item in query('SELECT cspark_execution_stats()')[0][0].split())
            assert stats['executor_entries']=='0' and stats['custom_scan_plans']=='0',stats
            query('SET cspark.native_planning=off')
            for denied in ['SELECT COUNT(*) FROM business.orders','EXPLAIN SELECT COUNT(*) FROM business.orders','EXPLAIN (FORMAT JSON, ANALYZE) SELECT COUNT(*) FROM business.orders']:
                failed(denied,'0A000')
            assert query('SELECT 1')==[['1']]
            query('SET cspark.native_planning=on')
            assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
            print('PASS native PG Query -> DuckDB nodes -> automatic Hash Stages; ACL/cache/Describe/Portal',flush=True)
            return
        if args.case=='network-frontend-boundaries':
            assert query('/* PG comment */ SELECT o."user_id" AS "Key",o.amount AS "a""b" FROM business.orders o WHERE ((o.amount>=10)) ORDER BY o.user_id LIMIT 3')==[['10','10'],['11','11'],['12','12']]
            assert query('SELECT o.user_id,COUNT(*) AS n FROM business.orders o -- line comment\n GROUP BY o.user_id ORDER BY o.user_id LIMIT 2')==[['0','1'],['1','1']]
            # Parser/binder guards belong to the real frontend, not the network executor fixture.
            for sql,state in [
                ('SELECT missing FROM business.orders','42703'),
                ('SELECT * FROM business.unregistered_relation','42P01'),
                ('SELECT amount,SUM(amount) FROM business.orders','42803'),
                ('SELECT amount FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id','42702'),
                ('SELECT user_id FROM business.orders GROUP BY amount','42803'),
                ('SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id HAVING COUNT(*)>0','42803'),
                ('SELECT user_id INTO public.forbidden_network FROM business.orders','0A000'),
                ('SELECT (','42601')]:
                failed(sql,state)
                assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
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
                bound=root/(name+'.bound');bound.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                command=['--native-query',bound,'--table',name+'='+str(path)]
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
                bound.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                text=explain_native(command)
                assert 'native_fragment' in text and ' local_plan' not in text,text
                assert query(sql)==[]
            # Removed options are rejected even when set to off; no hidden compatibility entry remains.
            for mode in ('on','off'):
                for arguments in ([binary,'coordinator-serve','127.0.0.1:0',root/('removed-coordinator-'+mode)],):
                    result=subprocess.run(list(map(str,arguments))+['--analyze-statistics',mode],
                                          capture_output=True,text=True,timeout=30)
                    assert result.returncode and 'unknown' in result.stderr,result
            print('PASS statistics contract: footer-only complete/missing, missing stays unknown, removed flags rejected and native rows',root)
            if args.case=='statistics-contract':return
        if args.case in (None,'optimizer'):
            cases=[("SELECT m.id,i.amount FROM business.money m JOIN business.items i ON m.id=i.id",'build=0'),
                   ("SELECT m.id,i.amount FROM business.items i JOIN business.money m ON m.id=i.id",'build=1')]
            for index,(sql,build) in enumerate(cases):
                saved=root/('cbo-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                command=['--native-query',saved,'--table','items='+str(typed),'--table','money='+str(money),'--partitions','3']
                normal=explain_native(command);costed=explain_native(command+['--native-optimizer-rule','join-order=off','--native-optimizer-rule','build-side-probe-side=off'])
                assert 'auto MapJoin build=' in costed and 'stored_bytes=' in costed and 'rows_upper=' in costed,costed
                (root/('cbo-'+str(index)+'.txt')).write_text(costed)
                files=[money,typed] if index==0 else [typed,money]
                chosen=min(range(2),key=lambda side:(files[side].stat().st_size,3 if files[side]==money else 23))
                assert 'auto MapJoin build='+str(chosen)+' port='+str(chosen+1)+' stored_bytes='+str(files[chosen].stat().st_size) in costed,costed
                forced=explain_native(command+['--join-strategy','shuffle'])
                assert 'auto MapJoin build=' not in forced and 'native_fragment' in forced,forced
                assert Counter(map(tuple,query(sql)))==Counter((str(i),str(i*10)) for i in (1,2,3))
            # Native selection uses fixed Parquet stored bytes even for variable-width payloads.
            missing_sql='SELECT m.id,i.label FROM business.money m JOIN business.items i ON m.id=i.id'
            missing_plan=root/'cbo-missing-width.bound'
            missing_plan.write_text(query('SELECT pg_catalog.cspark_compile('+literal(missing_sql)+')')[0][0])
            missing_command=list(command);missing_command[missing_command.index('--native-query')+1]=missing_plan
            missing=explain_native(missing_command)
            (root/'cbo-missing-width.txt').write_text(missing)
            assert 'auto MapJoin build=' in missing and 'stored_bytes=' in missing,missing
            assert Counter(map(tuple,query(missing_sql)))==Counter((str(i),'你好') for i in (1,2,3))
            bad=subprocess.run(list(map(str,[binary,'coordinator-serve','127.0.0.1:0',root/'unknown-aqe','--aqe-rule','unknown=on'])),capture_output=True,text=True,timeout=30)
            assert bad.returncode and 'unknown AQE rule' in bad.stderr,bad
            assert query('SELECT id FROM (SELECT id FROM business.money ORDER BY id) s ORDER BY id')==[['1'],['2'],['3']]
            replay_sql='SELECT o.user_id,m.id FROM business.orders o JOIN business.money m ON o.user_id=m.id'
            replay_plan=root/'aqe-rules.bound';replay_plan.write_text(query('SELECT pg_catalog.cspark_compile('+literal(replay_sql)+')')[0][0])
            for mode in ('off','master-off','broadcast','coalesce'):
                job=root/('aqe-'+mode)
                arguments=['--native-query',replay_plan,'--table','orders='+str(file),'--table','money='+str(money),'--partitions','3','--join-strategy','shuffle','--aqe-rule','skew=off','--aqe-rule','broadcast='+('on' if mode=='broadcast' else 'off'),'--aqe-rule','coalesce='+('on' if mode=='coalesce' else 'off')]
                if mode=='master-off':arguments.extend(['--aqe','off','--aqe-rule','broadcast=on','--aqe-rule','coalesce=on'])
                output=execute_native(job,arguments);(root/('aqe-'+mode+'.txt')).write_text(output)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                assert Counter(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall())==Counter((i,i) for i in (1,2,3))
                diagnostic=json.loads((job/'aqe-diagnostics.json').read_text());assert diagnostic['advisory'] and diagnostic['version']==1,diagnostic
                events=diagnostic['events']
                activated=[i for i,e in enumerate(events) if e['phase']=='activation' and e['outcome']=='completed']
                retired=[e for e in events if e['phase'] in ('publication','writer-install')]
                assert not retired,diagnostic
                if mode=='coalesce':
                    assert activated,diagnostic
                    assert any(e['phase']=='candidate' and e['rule']==mode and e['outcome']=='selected' for e in events),diagnostic
                    for index in activated:
                        revision_id=events[index]['revision'];stage_id=events[index]['stage']
                        previous=-1
                        for phase in ('proof-validation','output-install','stage-install','coordinator-install'):
                            completed=[i for i,e in enumerate(events[:index]) if e['phase']==phase and e['outcome']=='completed' and e['revision']==revision_id and e['stage']==stage_id]
                            assert len(completed)==1 and previous<completed[0],(phase,diagnostic)
                            previous=completed[0]
                else:
                    assert not activated,diagnostic
                    if mode=='broadcast':assert any(e['phase']=='candidate' and e['rule']=='broadcast' and e['outcome']=='disabled' for e in events),diagnostic
                revision=job/'result-coalescing.plan'
                assert not revision.exists(),(mode,output)
            observer_off=root/'aqe-observer-off';observer_arguments=list(arguments)
            previous=os.environ.get('CSPARK_AQE_DIAGNOSTICS');os.environ['CSPARK_AQE_DIAGNOSTICS']='0'
            try:output=execute_native(observer_off,observer_arguments)
            finally:
                if previous is None:os.environ.pop('CSPARK_AQE_DIAGNOSTICS',None)
                else:os.environ['CSPARK_AQE_DIAGNOSTICS']=previous
            assert not (observer_off/'aqe-diagnostics.json').exists() and not (observer_off/'result-coalescing.plan').exists(),output
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            assert Counter(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall())==Counter((i,i) for i in (1,2,3))


            print('PASS native metadata build sides, stored bytes, explicit Shuffle policy, AQE lifecycle and rows',root)
            if args.case=='optimizer':return
        if args.case in (None,'optimizer-next'):
            query('SET join_collapse_limit=1');query('SET from_collapse_limit=1')
            sql='SELECT COUNT(*),SUM(a.v+b.v+c.v+d.v) FROM business.join_order_1 a JOIN business.join_order_3 c ON a.k=c.k JOIN business.join_order_4 d ON c.k=d.k JOIN business.join_order_2 b ON d.k=b.k'
            bound=root/'join-order.bound';bound.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
            command=['--native-query',bound,'--partitions','3']
            for name,path in optimizer_tables:command.extend(['--table',name+'='+str(path)])
            described=explain_native(command+['--native-optimizer-rule','join-order=on'])
            (root/'join-order-explain.txt').write_text(described)
            assert 'native_fragment' in described and 'join-order=on' in described,described
            assert 'native optimizer: fixed DuckDB defaults' in described,described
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
                    saved_plan=(job/'execution.plan').read_bytes()
                    query_id='unsupported-retired-resume'
                    replay=subprocess.run(list(map(str,[binary,'resume-query',job,query_id,endpoint])),capture_output=True,text=True,timeout=30)
                    (root/'join-order-resume.txt').write_text(replay.stdout+replay.stderr)
                    assert replay.returncode==2 and 'Usage:' in replay.stderr and 'resume-query' not in replay.stderr,replay
                    assert (job/'execution.plan').read_bytes()==saved_plan,'resume recompiled CBO graph'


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
        peer_endpoint=start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker-peer'],'worker-peer')
        peer_process=children[-1]
        query('SET search_path=business,pg_catalog,public; SET cspark.partitions=3')
        if args.case is None:
            q96=q96_path.read_text()
            expected_q96=[[str(v) for v in row] for row in db.execute(q96).fetchall()]
            assert expected_q96==[['2']] and query(q96)==expected_q96
            (root/'q96.bound').write_text(query('SELECT pg_catalog.cspark_compile('+literal(q96)+')')[0][0])
            q19_path=ROOT/'scripts/tpcds/queries/q19.sql'
            assert hashlib.sha256(q19_path.read_bytes()).hexdigest()==pin['query_sha256']['q19.sql']
            q19=q19_path.read_text()
            expected_q19=[[None if v is None else str(v) for v in row] for row in db.execute(q19).fetchall()]
            assert expected_q19==[['42','brand','43','maker','49.36']],expected_q19
            assert query(q19)==expected_q19
            (root/'q19.bound').write_text(query('SELECT pg_catalog.cspark_compile('+literal(q19)+')')[0][0])
            (root/'q19-acceptance.json').write_text(json.dumps({'sql_sha256':pin['query_sha256']['q19.sql'],'expected':expected_q19,'original_source_types':True,'partitions':3,'workers':[worker_endpoint,peer_endpoint]},indent=2)+'\n')
        db.execute('CREATE VIEW orders AS SELECT * FROM read_parquet('+literal(file)+')')
        if args.case=='integer-types':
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
                        (root/(typ+'-aggregate.bound')).write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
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
                        saved=root/(typ+'-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                        composition=shlex.split(saved.read_text())[2]
                        source_kind={'tinyint':14,'utinyint':15,'usmallint':16,'uinteger':17,'ubigint':18}[typ]
                        assert 'field 2 "value" '+str(source_kind)+' ' in composition,composition
                        physical=explain_native(['--native-query',saved,'--partitions','3','--join-strategy','shuffle','--table',name+'='+str(integer_files[name])])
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
                for index,sql in enumerate(queries):
                    oracle=sql.replace(relation,name);width=len(db.execute(oracle).description)
                    rows=db.execute('SELECT '+','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(width))+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(width))+')').fetchall()
                    expected=[[v.replace(' (BC)','')+' BC' if v is not None and ' (BC)' in v else v for v in row] for row in rows]
                    actual=query(sql);assert actual==expected,(sql,actual,expected)
                    record={'sql':sql,'rows':len(actual)}
                    if index in (0,2,3):
                        saved=root/(typ+'-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                        physical=explain_native(['--native-query',saved,'--partitions','3','--join-strategy','shuffle','--table',name+'='+str(temporal_files[name])])
                        saved.with_suffix('.txt').write_text(physical);record['plan']=str(saved.with_suffix('.txt'))
                        # Native Gather is valid for these tiny sources; full row/type/binary checks remain.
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
            failed("SELECT '01:00:00+00'::timetz FROM business.time_values",'0A000')
            failed("SELECT INTERVAL '1 microsecond' FROM business.time_values",'0A000')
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
                    saved=root/('timestamp-plan-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                    physical=explain_native(['--native-query',saved,'--partitions','3','--join-strategy','shuffle','--table','timestamp_values='+str(timestamp_file)])
                    saved.with_suffix('.txt').write_text(physical)
                    # Native Gather is valid for these tiny sources; full row/type/binary checks remain.
                    assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                evidence.append({'sql':sql,'rows':len(actual)})
            # Fixed canonical constants must survive other session output styles.
            query("SET DateStyle='SQL, DMY'")
            assert query("SELECT '2000-02-29 12:34:56.123456'::timestamp FROM business.timestamp_values WHERE id=0")==[['29/02/2000 12:34:56.123456']]
            query("SET DateStyle='ISO, YMD'")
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
            for sql in queries:
                oracle=sql.replace('business.blob_values','blob_values').replace("'\\x00015c80ff'::bytea","from_hex('00015c80ff')").replace("'\\x'::bytea","from_hex('')")
                expected=[[None if v is None else '\\x'+v.hex() if isinstance(v,bytes) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
                record={'sql':sql,'rows':len(actual)}
                if sql in (queries[0],queries[6],queries[9]):
                    saved=root/('blob-plan-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                    physical=explain_native(['--native-query',saved,'--partitions','3','--join-strategy','shuffle','--table','blob_values='+str(blob_file)])
                    plan_file=saved.with_suffix('.txt');plan_file.write_text(physical);record['physical_plan']=str(plan_file)
                    # Native Gather is valid for these tiny sources; full row/type/binary checks remain.
                    assert 'native_fragment' in physical and ' local_plan' not in physical,physical
                evidence.append(record)
            query('SET bytea_output=escape')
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
            query('SET bytea_output=hex');assert query('SELECT COUNT(*) FROM business.blob_values WHERE value IS NULL')==[['1']]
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
                    saved=root/('uuid-plan-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                    physical=explain_native(['--native-query',saved,'--partitions','3','--join-strategy','shuffle','--table','uuid_values='+str(uuid_file)])
                    plan_file=saved.with_suffix('.txt');plan_file.write_text(physical);record['physical_plan']=str(plan_file)
                    # Native Gather is valid for these tiny sources; full row/type/binary checks remain.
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
                average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
            (root/'conditional-decimal-avg-acceptance.json').write_text(json.dumps(average_evidence,indent=2)+'\n')
            print('PASS conditional bounded DECIMAL AVG and retained error boundaries',flush=True)
            return
        if args.case in ('domain-adoption', 'mixed-group-boundaries', 'mixed-group-control', 'grouped-local-having', 'grouped-local-boundaries', 'cte-having-candidate', 'having-only-boundaries', 'having-only-correlation', 'row-having-witness', 'row-having-input', 'mixed-having-control', 'mixed-aggregate-having', 'having-input-witness', 'aggregate-having-input', 'aggregate-result-control', 'multi-aggregate', 'nested-grouped-aggregate', 'nested-aggregate', 'nested-aggregate-audit', 'nested-distinct-hash', 'nested-slice-distinct', 'nested-slice-sort', 'nested-slice-order', 'nested-slice', 'deferred-error', 'nested-slice-audit', 'derived-slice-demand', 'cte-slice-demand', 'slice-combination-audit', 'parameter-acl', 'parameter-prefix', 'parameter-slice', 'slice-guard', 'constant-slice', 'parameter-slice-audit', 'global-aggregate-slice', 'correlated-slice', 'correlated-top-one', 'postgroup-quantified', 'grouped-distinct', 'mixed-distinct', 'distinct-quantified', 'distinct-scalar', 'distinct-scalar-audit', 'mixed-numeric-quantified', 'grouped-quantified', 'aggregate-quantified', 'simple-case-nested', 'conditional-nested-cardinality', 'grouped-nested-cardinality', 'nested-cardinality', 'implicit-partition-prefix', 'partition-window-prefix', 'filtered-window-aggregate', 'filtered-window-prefix', 'window-consumer-audit', 'typed-scalar', 'nested-scalar', 'correlated-quantified', 'closeout-audit', 'window-prefix', 'grouping-series', 'expression-exists', 'boolean-exists', 'compound-exists', 'comparison-exists', 'window-initialization', 'calendar-expression', 'aggregate-demand'):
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
                if args.case=='expression-exists' and ('LIMIT (1+1)' in sql or 'OFFSET (1+1)' in sql or 'LIMIT (1-1)' in sql):
                    rows,errors,_,_=client.query(sql)
                    assert not rows and errors and errors[0]['C']=='0A000' and 'unsupported_slice_expression' in errors[0]['M'],(sql,rows,errors)
                    evidence.append({'sql':sql,'sqlstate':'0A000','message':errors[0]['M'],'contract':'native LIMIT accepts literals and external parameters'})
                    return []
                if args.case in ('scalar-consumers','scalar-boundary','regr-demand','aggregate-demand','window-prefix','calendar-expression') or (args.case=='expression-exists' and 'generate_series(' not in prepared_reference(sql,oracle_prepared)):
                    reference=None
                    if sql.startswith('EXECUTE scalar_case_parameter('):
                        argument=sql[len('EXECUTE scalar_case_parameter('):-1]
                        reference='SELECT id,CASE WHEN id<=CAST('+argument+' AS INTEGER) THEN 7 ELSE (SELECT id FROM read_parquet('+literal(typed)+')) END v FROM read_parquet('+literal(typed)+') LIMIT 1'
                    if args.case=='scalar-boundary' and sql.startswith('EXECUTE '):
                        name,argument=sql[len('EXECUTE '):-1].split('(',1)
                        prepared_body={'scalar_binding':body,'joined_scalar_binding':joined_body if name=='joined_scalar_binding' else body,'aggregate_scalar_binding':aggregate_body if name=='aggregate_scalar_binding' else body}[name]
                        reference=prepared_body.replace('$1','CAST('+argument+' AS INTEGER)').replace('business.items','read_parquet('+literal(typed)+')')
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
            if args.case in ('mixed-group-boundaries','mixed-group-control','grouped-local-having','grouped-local-boundaries'):
                results=[];failures=[];guards=[]
                source='(VALUES (-1,1),(-1,2),(0,1),(1,1),(1,2),(2,1),(NULL::integer,1)) b(k,s)'
                inner='(SELECT c.v FROM (VALUES (-1,7),(-1,8),(0,NULL::integer),(1,10),(1,11),(2,20)) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2)'
                shapes=[('maximum',f'MAX({inner})','b.k>$3'),('count',f'COUNT({inner})','b.k>$3'),('and_aggregate',f'MAX({inner})','b.k>$3 AND COUNT(*)>1'),('multiple',f'MAX({inner})=MIN({inner})','b.k>$3'),('case',f'MAX({inner})','CASE WHEN b.k>$3 THEN TRUE ELSE FALSE END'),('null_or',f'MAX({inner})','b.k IS NULL OR b.k>$3')]
                if args.case=='mixed-group-control':
                    shapes=[
                        ('having_or',f'MAX({inner})','b.k>$3 OR COUNT(*)>1'),
                        ('having_case',f'MAX({inner})','CASE WHEN b.k>$3 THEN COUNT(*)>1 ELSE FALSE END'),
                        ('having_coalesce',f'MAX({inner})','COALESCE(b.k>$3,COUNT(*)>1)'),
                        ('having_value','COUNT(*)',f'MAX({inner})>b.k'),
                        ('result_case',f'CASE WHEN b.k>$3 THEN MAX({inner}) ELSE 7 END','COUNT(*)>0'),
                        ('key_result','b.k',f'MAX({inner})>0 OR b.k>$3'),
                        ('having_multiple','COUNT(*)',f'b.k>$3 OR MAX({inner})>MIN({inner})'),
                    ]
                for name,value,having in ([] if args.case in ('grouped-local-boundaries','mixed-group-boundaries') else shapes):
                    body=f'SELECT a.k,(SELECT {value} FROM {source} WHERE b.k=a.k GROUP BY b.k HAVING {having}) FROM (VALUES (-1),(0),(1),(1),(2),(3),(NULL::integer)) a(k) ORDER BY a.k'
                    query('PREPARE grouped_local(bigint,bigint,integer) AS '+body);oracle('PREPARE grouped_local(bigint,bigint,integer) AS '+body)
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for threshold in ['-2','1','10','NULL']:
                            for bounds in ['1,0','0,0','NULL,0','-1,0','-1,-1']:
                                execute=f'EXECUTE grouped_local({bounds},{threshold})';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                if pg_errors:
                                    state=pg_errors[0]['C'];message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                                    assert errors and message in errors[0]['M'],(name,mode,threshold,bounds,rows,errors,pg_errors)
                                    failures.append({'name':name,'mode':mode,'threshold':threshold,'bounds':bounds,'sql':body,'pg':state,'cpp':errors[0]['C']})
                                else:
                                    assert not errors and rows==expected,(name,mode,threshold,bounds,rows,errors,expected)
                                    results.append({'name':name,'mode':mode,'threshold':threshold,'bounds':bounds,'sql':body,'rows':rows})
                    query('DEALLOCATE grouped_local');oracle('DEALLOCATE grouped_local');print('PASS grouped local '+name+' comparisons='+str(len(results)+len(failures)),flush=True)
                if results or failures:(root/'grouped-local-matrix.json').write_text(json.dumps({'results':results,'errors':failures},indent=2)+'\n')
                fixed=inner.replace('$1','NULL').replace('$2','0');negative=inner.replace('$1','-1').replace('$2','-1')
                body=f'SELECT a.k,(SELECT MAX({negative}) FROM {source} WHERE b.k=a.k GROUP BY b.k HAVING b.k>10) FROM (VALUES (-1),(1),(2),(NULL::integer)) a(k) ORDER BY a.k'
                rows=check(body);assert all(row[1] is None for row in rows),rows
                wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0];assert 'CSPARK_LOCAL_PLAN' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                (root/'grouped-local.bound').write_text(wire);guards.append({'name':'filtered_negative_bounds_owned','bound':'grouped-local.bound'})
                bodies=[
                    'SELECT b.k,COUNT(*),generate_series(1,2) AS value FROM (VALUES (-1),(1),(1),(2)) b(k) GROUP BY b.k HAVING b.k>0 ORDER BY b.k,value',
                    'SELECT b.k,COUNT(*),ROW_NUMBER() OVER (ORDER BY b.k) AS n FROM (VALUES (-1),(1),(1),(2)) b(k) GROUP BY b.k HAVING b.k>0 ORDER BY b.k',
                    'SELECT a.k,(SELECT b.k FROM (VALUES (-1),(0),(1),(2)) b(k) WHERE b.k=a.k GROUP BY b.k HAVING b.k>0) FROM (VALUES (-1),(0),(1),(2),(3),(NULL::integer)) a(k) ORDER BY a.k',
                    'SELECT a.k,a.j,(SELECT MAX((SELECT v FROM (VALUES (1,1,7),(1,2,10),(1,2,11),(2,1,20)) c(k,j,v) WHERE c.k=b.k AND c.j=b.j)) FROM (VALUES (1,1),(1,2),(2,1),(2,NULL::integer)) b(k,j) WHERE b.k=a.k AND b.j=a.j GROUP BY b.k,b.j HAVING b.j<2) FROM (VALUES (1,1),(1,2),(2,1),(2,NULL::integer),(3,1)) a(k,j) ORDER BY a.k,a.j',
                    "SELECT a.k,(SELECT MAX((SELECT v FROM (VALUES (1,7),(1,8),(2,20)) c(k,v) WHERE c.k=b.k LIMIT 1)) FROM (VALUES (1),(2)) b(k) WHERE b.k=a.k GROUP BY b.k HAVING b.k>0) FROM (VALUES ('1'::bigint),('4294967297'::bigint),('-1'::bigint)) a(k) ORDER BY a.k",
                    "SELECT a.k,a.d,(SELECT MAX((SELECT v FROM (VALUES (1,7),(1,8),(2,20)) c(k,v) WHERE c.k=b.k)) FROM (VALUES (1,DATE '2026-10-01'),(2,DATE '2026-10-02')) b(k,d) WHERE b.k=a.k AND b.d=a.d GROUP BY b.k,b.d HAVING b.d>DATE '2026-10-01') FROM (VALUES (1,DATE '2026-10-01'),(2,DATE '2026-10-02'),(3,DATE '2026-10-03')) a(k,d) ORDER BY a.k",
                    f'WITH input(k,s) AS MATERIALIZED (VALUES (-1,1),(1,1),(2,1)) SELECT a.k,(SELECT MAX({fixed}) FROM input b WHERE b.k=a.k GROUP BY b.k HAVING b.k>1) FROM (VALUES (-1),(1),(2),(3)) a(k) ORDER BY a.k',
                ]
                for body in bodies:
                    rows=check(body);guards.append({'name':'group_keys_types_cte','sql':body,'rows':rows})
                if args.case=='mixed-group-boundaries':
                    for name,key in [('cast','CAST(b.k AS BIGINT)'),('parameter_case','CASE WHEN $3>0 THEN b.k ELSE 0 END'),('source_where','b.k')]:
                        extra_where=' AND b.s<$3' if name=='source_where' else ''
                        body=f'SELECT a.k,(SELECT CASE WHEN ({key})>0 THEN MAX({inner}) ELSE 7 END FROM {source} WHERE ({key})=a.k{extra_where} GROUP BY {key} HAVING COUNT(*)>0) FROM (VALUES (-1),(0),(1),(2),(3),(NULL::integer)) a(k) ORDER BY a.k'
                        query('PREPARE group_expression(bigint,bigint,integer) AS '+body);oracle('PREPARE group_expression(bigint,bigint,integer) AS '+body)
                        for mode in ['force_custom_plan','force_generic_plan']:
                            query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                            for threshold in (['0','2','NULL'] if name=='source_where' else ['0','1','NULL']):
                                for bounds in ['1,0','NULL,0','-1,-1']:
                                    execute=f'EXECUTE group_expression({bounds},{threshold})';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                    if pg_errors:
                                        state=pg_errors[0]['C'];message={'21000':'more than one row','2201X':'OFFSET must not be negative'}[state]
                                        assert errors and message in errors[0]['M'],(name,mode,threshold,bounds,rows,errors,pg_errors)
                                    else:assert not errors and rows==expected,(name,mode,threshold,bounds,rows,errors,expected)
                                    guards.append({'name':'group_expression_demand','key':name,'mode':mode,'threshold':threshold,'bounds':bounds,'pg':pg_errors[0]['C'] if pg_errors else 'rows','rows':rows})
                        query('DEALLOCATE group_expression');oracle('DEALLOCATE group_expression')
                    body=f'SELECT a.k,DENSE_RANK() OVER (ORDER BY a.k),(SELECT MAX({inner.replace("$1","1").replace("$2","0")}) FROM {source} WHERE 0=a.k GROUP BY (0::integer) HAVING COUNT(*)>0) FROM (VALUES (0),(1)) a(k) ORDER BY a.k'
                    rows=check(body);guards.append({'name':'constant_group_legacy_demand','sql':body,'rows':rows})
                if args.case in ('mixed-group-control','mixed-group-boundaries'):
                    for name,group,having in [('nonfixed','b.k,b.s',f'b.k>0 OR MAX({inner})>0'),('outer_control','b.k','CASE WHEN a.k>0 THEN COUNT(*)>0 ELSE FALSE END')]:
                        body=f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k GROUP BY {group} HAVING {having}) FROM (VALUES (1),(2)) a(k)'
                        rows,errors,_,_=client.query('PREPARE mixed_group_'+name+'(bigint,bigint) AS '+body);phase='PREPARE'
                        if not errors:rows,errors,_,_=client.query('EXECUTE mixed_group_'+name+'(1,0)');phase='EXECUTE'
                        assert errors and errors[0]['C']=='0A000',(name,phase,rows,errors)
                        guards.append({'name':name+'_not_opened','phase':phase,'cpp':'0A000'})
                for name,having,group in [('failable','b.k/$3>0','b.k'),('grouping_sets','b.k>0','ROLLUP(b.k)')]:
                    body=f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k GROUP BY {group} HAVING {having}) FROM (VALUES (1),(2)) a(k)'
                    rows,errors,_,_=client.query('PREPARE grouped_local_'+name+'(bigint,bigint,integer) AS '+body);phase='PREPARE'
                    if not errors:rows,errors,_,_=client.query('EXECUTE grouped_local_'+name+'(1,0,0)');phase='EXECUTE'
                    assert errors and errors[0]['C']=='0A000',(name,phase,rows,errors)
                    guards.append({'name':name+'_not_moved','phase':phase,'cpp':'0A000'})
                query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id,active) ON business.items TO cspark_reader; GRANT SELECT(id,price) ON business.money TO cspark_reader; SET ROLE cspark_reader')
                body='SELECT a.id,(SELECT MAX((SELECT price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2)) FROM business.items b WHERE b.id=a.id AND b.active=a.active GROUP BY b.id,b.active HAVING b.active) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                query('PREPARE grouped_local_acl(bigint,bigint) AS '+body);assert query('EXECUTE grouped_local_acl(-1,-1)')==[['0',None],['1',None]]
                query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE grouped_local_acl(-1,-1)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                query('RESET ROLE');guards.append({'name':'local_filter_cached_revoke','cpp':'42501'})
                (root/('mixed-group-boundaries.json' if args.case=='mixed-group-boundaries' else 'mixed-group-control-acceptance.json' if args.case=='mixed-group-control' else 'grouped-local-boundaries.json' if args.case=='grouped-local-boundaries' else 'grouped-local-acceptance.json')).write_text(json.dumps({'results':results,'errors':failures,'guards':guards},indent=2)+'\n')
                print('PASS grouped local HAVING '+str(len(results))+' PG results and '+str(len(failures))+' errors and '+str(len(guards))+' guards',flush=True);return
            if args.case=='cte-having-candidate':
                results=[];guards=[]
                for materialization in ['', 'MATERIALIZED ', 'NOT MATERIALIZED ']:
                    for empty in [False,True]:
                        seed='SELECT v FROM (VALUES (1),(2),(2),(NULL::integer)) s(v)'+(' WHERE FALSE' if empty else '')
                        for target,source in [('COUNT(*)','base b'),('MAX(b.v)','chain b'),('COUNT(*)','base b JOIN base c ON b.v=c.v')]:
                            body=f'WITH base(v) AS {materialization}({seed}),chain(v) AS MATERIALIZED (SELECT v FROM base) SELECT a.id,(SELECT {target} FROM {source} WHERE b.v<$2 OR b.v IS NULL HAVING a.flag) FROM (VALUES (1,$1),(2,TRUE),(3,FALSE),(4,NULL::boolean),(5,$1)) a(id,flag) ORDER BY a.id'
                            query('PREPARE cte_having(boolean,bigint) AS '+body);oracle('PREPARE cte_having(boolean,bigint) AS '+body)
                            for mode in ['force_custom_plan','force_generic_plan']:
                                query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                                for flag in ['TRUE','FALSE','NULL']:
                                    for bound in ['0','2','10']:
                                        execute=f'EXECUTE cte_having({flag},{bound})';expected=oracle(execute);rows=query(execute);assert rows==expected,(materialization,empty,target,source,mode,flag,bound,rows,expected)
                                        results.append({'materialization':materialization,'empty':empty,'target':target,'source':source,'mode':mode,'flag':flag,'bound':bound,'sql':body,'rows':rows})
                            query('DEALLOCATE cte_having');oracle('DEALLOCATE cte_having')
                            print('PASS CTE candidate comparisons='+str(len(results)),flush=True)
                flags='(VALUES (FALSE),(TRUE),(NULL::boolean)) a(flag)'
                bodies=[
                    f'WITH base(v) AS MATERIALIZED (VALUES (99)),chain(v) AS MATERIALIZED (SELECT v FROM base) SELECT a.flag,(WITH base(v) AS MATERIALIZED (VALUES (7)) SELECT MAX(v) FROM chain HAVING a.flag) FROM {flags} ORDER BY a.flag',
                    f'WITH base(v) AS MATERIALIZED (VALUES (1),(2)),rows AS MATERIALIZED (SELECT a.flag,(SELECT COUNT(*) FROM base HAVING a.flag) AS n FROM {flags}) SELECT flag,n FROM rows ORDER BY flag',
                    f'WITH base(v) AS MATERIALIZED (VALUES (1),(2)) SELECT a.flag,(SELECT MAX(v) FROM base HAVING a.flag) FROM {flags} GROUP BY ROLLUP(a.flag) ORDER BY a.flag',
                ]
                for body in bodies:
                    rows=check(body);guards.append({'name':'scope_shadow_depth_group','sql':body,'rows':rows})
                wire=query('SELECT pg_catalog.cspark_compile('+literal(bodies[1])+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                (root/'cte-having.bound').write_text(wire);guards.append({'name':'owned_cte_candidate','bound':'cte-having.bound'})
                for name,body in [
                    ('row_binding',f'SELECT a.flag,(WITH base(v) AS MATERIALIZED (SELECT a.id) SELECT MAX(v) FROM base HAVING a.flag) FROM (VALUES (1,FALSE),(2,NULL::boolean)) a(id,flag)'),
                    ('failable',f'WITH base(v) AS MATERIALIZED (SELECT 1/v FROM (VALUES (0),(1)) s(v)) SELECT a.flag,(SELECT MAX(v) FROM base HAVING a.flag) FROM {flags}'),
                ]:
                    rows,errors,_,_=client.query('PREPARE cte_candidate_'+name+' AS '+body);phase='PREPARE'
                    if not errors:rows,errors,_,_=client.query('EXECUTE cte_candidate_'+name);phase='EXECUTE'
                    assert errors and errors[0]['C']=='0A000',(name,phase,rows,errors)
                    guards.append({'name':name+'_rejected','phase':phase,'cpp':'0A000'})
                query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id,active) ON business.items TO cspark_reader; GRANT SELECT(price) ON business.money TO cspark_reader; SET ROLE cspark_reader')
                query('PREPARE cte_candidate_acl AS WITH base AS MATERIALIZED (SELECT price FROM business.money) SELECT a.id,(SELECT MAX(price) FROM base HAVING a.active) FROM business.items a WHERE a.id<2 ORDER BY a.id')
                assert query('EXECUTE cte_candidate_acl')==[['0',None],['1',None]]
                query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE cte_candidate_acl');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                query('RESET ROLE');guards.append({'name':'external_cte_cached_revoke','cpp':'42501'})
                (root/'cte-candidate-acceptance.json').write_text(json.dumps({'results':results,'guards':guards},indent=2)+'\n')
                print('PASS CTE aggregate candidate '+str(len(results))+' PG results and '+str(len(guards))+' guards',flush=True);return
            if args.case in ('having-only-correlation','having-only-boundaries'):
                results=[];guards=[]
                shapes=[('count','COUNT(*)','a.flag'),('maximum','MAX(b.v)','a.flag'),('count_value','COUNT(b.v)','a.flag'),('and_count','MIN(b.v)','a.flag AND COUNT(*)>1'),('coalesce_flag','MAX(b.v)','COALESCE(a.flag,TRUE)'),('numeric',"MAX(CAST(b.v AS NUMERIC(38,0)))",'a.flag'),('bigint_numeric',"MAX(CAST(b.v AS NUMERIC(19,0)))",'a.flag')]
                for empty in ([] if args.case=='having-only-boundaries' else [False,True]):
                    for name,value,having in shapes:
                        data="(VALUES ('-9223372036854775808'::bigint),('9223372036854775807'::bigint),(NULL::bigint)) b(v)" if name=='bigint_numeric' else '(VALUES (1),(2),(2),(NULL::integer)) b(v)'
                        where='FALSE' if empty else '$2>0 OR b.v IS NULL' if name=='bigint_numeric' else 'b.v<$2 OR b.v IS NULL'
                        body=f'SELECT a.id,(SELECT {value} FROM {data} WHERE {where} HAVING {having}) FROM (VALUES (1,$1),(2,TRUE),(3,FALSE),(4,NULL::boolean),(5,$1)) a(id,flag) ORDER BY a.id'
                        query('PREPARE having_only(boolean,bigint) AS '+body);oracle('PREPARE having_only(boolean,bigint) AS '+body)
                        for mode in ['force_custom_plan','force_generic_plan']:
                            query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                            for flag in ['TRUE','FALSE','NULL']:
                                for bound in ['0','2','10']:
                                    execute=f'EXECUTE having_only({flag},{bound})';expected=oracle(execute);rows=query(execute);assert rows==expected,(name,empty,mode,flag,bound,rows,expected)
                                    results.append({'name':name,'empty':empty,'mode':mode,'flag':flag,'bound':bound,'sql':body,'rows':rows})
                        query('DEALLOCATE having_only');oracle('DEALLOCATE having_only')
                        print('PASS HAVING-only '+name+' empty='+str(empty)+' comparisons='+str(len(results)),flush=True)
                if args.case=='having-only-boundaries':
                    for name,typ,precision,scale,low,high in [
                        ('smallint','smallint',5,0,'-32768','32767'),
                        ('integer','integer',10,0,'-2147483648','2147483647'),
                        ('scaled_bigint','bigint',23,4,'-9223372036854775808','9223372036854775807'),
                    ]:
                        body=f"SELECT a.flag,(SELECT MAX(CAST(b.v AS NUMERIC({precision},{scale}))) FROM (VALUES ('{low}'::{typ}),('{high}'::{typ}),(NULL::{typ})) b(v) HAVING a.flag) FROM (VALUES (FALSE),(TRUE),(NULL::boolean)) a(flag) ORDER BY a.flag"
                        rows=check(body);guards.append({'name':name+'_full_range','sql':body,'rows':rows})
                    body='SELECT a.flag,(SELECT MAX(CAST($1 AS NUMERIC(19,0))) FROM (VALUES (1)) b(v) HAVING a.flag) FROM (VALUES (FALSE),(TRUE),(NULL::boolean)) a(flag) ORDER BY a.flag'
                    query('PREPARE having_only_integer_param(bigint) AS '+body);oracle('PREPARE having_only_integer_param(bigint) AS '+body)
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for value in ['-9223372036854775808','9223372036854775807','NULL']:
                            execute='EXECUTE having_only_integer_param('+value+')';expected=oracle(execute);rows=query(execute);assert rows==expected,(mode,value,rows,expected)
                            guards.append({'name':'integer_param_full_range','mode':mode,'value':value,'rows':rows})
                base='SELECT a.flag,(SELECT COUNT(*) FROM (VALUES (1),(2)) b(v) HAVING a.flag) FROM (VALUES (FALSE),(TRUE),(NULL::boolean),(TRUE)) a(flag)'
                for body in [base+' ORDER BY a.flag',base+' GROUP BY ROLLUP(a.flag) ORDER BY a.flag']:
                    rows=check(body);guards.append({'name':'direct_and_grouped_consumers','sql':body,'rows':rows})
                body='SELECT a.flag,(WITH base(v) AS MATERIALIZED (VALUES (1),(2),(NULL::integer)) SELECT COUNT(v) FROM base HAVING a.flag) FROM (VALUES (FALSE),(TRUE),(NULL::boolean)) a(flag) ORDER BY a.flag'
                rows=check(body);guards.append({'name':'query_owned_cte','sql':body,'rows':rows})
                wire=query('SELECT pg_catalog.cspark_compile('+literal(base+' ORDER BY a.flag')+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN 52' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                (root/'having-only.bound').write_text(wire);guards.append({'name':'owned_candidate','bound':'having-only.bound'})
                for name,target,group in [('failable','MAX(1/b.v)',''),('narrow_cast','MAX(CAST(b.v AS NUMERIC(1,0)))',''),('grouped','COUNT(*)',' GROUP BY b.v')]:
                    body=f'SELECT (SELECT {target} FROM (VALUES (0),(100)) b(v){group} HAVING a.flag) FROM (VALUES (FALSE),(NULL::boolean)) a(flag)'
                    rows,errors,_,_=client.query('PREPARE having_only_'+name+' AS '+body);phase='PREPARE'
                    if not errors:rows,errors,_,_=client.query('EXECUTE having_only_'+name);phase='EXECUTE'
                    assert errors and errors[0]['C']=='0A000',(name,phase,rows,errors)
                    guards.append({'name':name+'_not_speculated','phase':phase,'cpp':'0A000'})
                query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id,active) ON business.items TO cspark_reader; GRANT SELECT(price) ON business.money TO cspark_reader; SET ROLE cspark_reader')
                query('PREPARE having_only_acl AS SELECT a.id,(SELECT MAX(price) FROM business.money HAVING a.active) FROM business.items a WHERE a.id<2 ORDER BY a.id')
                rows=query('EXECUTE having_only_acl');assert rows==[['0',None],['1',None]],rows
                query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE having_only_acl');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                query('RESET ROLE');guards.append({'name':'closed_candidate_cached_revoke','cpp':'42501'})
                (root/('having-only-boundaries.json' if args.case=='having-only-boundaries' else 'having-only-acceptance.json')).write_text(json.dumps({'results':results,'guards':guards},indent=2)+'\n')
                print('PASS HAVING-only correlation '+str(len(results))+' PG results and '+str(len(guards))+' guards',flush=True);return
            if args.case in ('row-having-witness','row-having-input','mixed-having-control','mixed-aggregate-having','aggregate-having-input','having-input-witness'):
                results=[];failures=[];guards=[];native_plans=[]
                inner='(SELECT c.v FROM (VALUES (1,7),(1,8),(2,NULL::integer)) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2)'
                source='(VALUES (1,1),(1,2),(2,1),(3,1)) b(k,s)'
                for grouped in ([] if args.case in ('having-input-witness','row-having-witness') else [False,True]):
                    group=' GROUP BY b.k' if grouped else ''
                    mixed_having=[
                        ('or_count',f'MAX({inner})','$3 OR COUNT(*)>0'),
                        ('reversed_or',f'MAX({inner})','COUNT(*)>0 OR $3'),
                        ('having_value',f'COUNT(*)',f'$3 OR MAX({inner})>0'),
                        ('two_values',f'MAX({inner})',f'$3 OR MIN({inner})>0'),
                    ]
                    controlled_having=[
                        ('case_count',f'MAX({inner})','CASE WHEN $3 THEN COUNT(*)>1 ELSE FALSE END'),
                        ('case_reverse',f'MAX({inner})','CASE WHEN $3 THEN FALSE ELSE COUNT(*)>1 END'),
                        ('simple_case',f'MAX({inner})','CASE $3 WHEN TRUE THEN COUNT(*)>1 ELSE FALSE END'),
                        ('coalesce_count',f'MAX({inner})','COALESCE($3,COUNT(*)>1)'),
                        ('having_case',f'COUNT(*)',f'CASE WHEN $3 THEN TRUE ELSE MAX({inner})>0 END'),
                        ('strict_null',f'MAX({inner})',f'MIN({inner})=NULL::integer'),
                        ('false_output',f'MAX({inner})','COUNT(*)<0'),
                    ]
                    row_having=[
                        ('row_parameter',f'MAX({inner})','a.flag'),
                        ('row_count_empty',f'COUNT({inner})','a.flag'),
                        ('row_and_aggregate',f'MAX({inner})','a.flag AND COUNT(*)>1'),
                        ('row_reversed_and',f'MAX({inner})','COUNT(*)>1 AND a.flag'),
                        ('row_coalesce',f'MAX({inner})','COALESCE(a.flag,FALSE)'),
                        ('row_null_test',f'MAX({inner})','a.flag IS NOT FALSE'),
                        ('row_plain_count','COUNT(*)','a.flag'),
                        ('row_multiple',f'MAX({inner})=MIN({inner})','a.flag'),
                    ]
                    independent_having=[
                        ('parameter',f'MAX({inner})','$3'),
                        ('count_empty',f'COUNT({inner})','$3'),
                        ('and_aggregate',f'MAX({inner})','$3 AND COUNT(*)>1'),
                        ('reversed_and',f'MAX({inner})','COUNT(*)>1 AND $3'),
                        ('constant_false',f'MAX({inner})','1=0'),
                        ('constant_null',f'MAX({inner})','NULL::boolean'),
                        ('multiple',f'MAX({inner})=MIN({inner})','$3'),
                    ]
                    for name,value,having in (row_having if args.case in ('row-having-input','row-having-witness') else controlled_having if args.case=='mixed-having-control' else mixed_having if args.case=='mixed-aggregate-having' else independent_having):
                        outer_rows='(VALUES (1,$3),(2,$3),(3,$3),(4,$3),(1,$3),(NULL::integer,$3)) a(k,flag)' if args.case in ('row-having-input','row-having-witness') else '(VALUES (1),(2),(3),(4)) a(k)'
                        body=f'SELECT a.k,(SELECT {value} FROM {source} WHERE b.k=a.k{group} HAVING {having}) FROM {outer_rows} ORDER BY a.k'
                        sql='PREPARE having_input(bigint,bigint,boolean) AS '+body;query(sql);oracle(sql)
                        for mode in ['force_custom_plan','force_generic_plan']:
                            query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                            if args.case=='mixed-having-control' and name=='case_count' and not grouped:
                                plan=json.loads(oracle('EXPLAIN (VERBOSE,FORMAT JSON) EXECUTE having_input(NULL,0,FALSE)')[0][0])
                                def plan_nodes(node):
                                    yield node
                                    for child in node.get('Plans',[]):yield from plan_nodes(child)
                                aggregates=[n for n in plan_nodes(plan[0]['Plan']) if n.get('Node Type')=='Aggregate']
                                assert aggregates,(mode,plan)
                                gates=[n for a in aggregates for n in a.get('Plans',[]) if n.get('Parent Relationship')=='Outer' and n.get('Node Type')=='Result' and n.get('One-Time Filter')=='false']
                                assert bool(gates)==(mode=='force_custom_plan'),(mode,plan)
                                native_plans.append({'mode':mode,'plan':plan,'constant_false_aggregate_input':bool(gates)})
                            for flag in ['TRUE','FALSE','NULL']:
                                for bounds in ['1,0','0,0','NULL,0','-1,0','-1,-1']:
                                    execute='EXECUTE having_input('+bounds+','+flag+')';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                    if pg_errors:
                                        state=pg_errors[0]['C'];message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                                        assert errors and message in errors[0]['M'],(name,mode,grouped,flag,bounds,rows,errors,pg_errors)
                                        failures.append({'name':name,'mode':mode,'grouped':grouped,'flag':flag,'bounds':bounds,'sql':body,'pg':pg_errors[0]['C'],'cpp':errors[0]['C']})
                                    else:
                                        assert not errors and rows==expected,(name,mode,grouped,flag,bounds,rows,errors,expected)
                                        results.append({'name':name,'mode':mode,'grouped':grouped,'flag':flag,'bounds':bounds,'sql':body,'rows':rows})
                        query('DEALLOCATE having_input');oracle('DEALLOCATE having_input')
                        if args.case in ('row-having-input','row-having-witness'):print('PASS row HAVING '+name+' grouped='+str(grouped)+' comparisons='+str(len(results)+len(failures)),flush=True)
                fake_inner=inner.replace('b.k','__aggregate_producer.k')
                body=f'SELECT (SELECT MAX({fake_inner}) FROM (SELECT t.k,(SELECT MAX(z.v) FROM (VALUES (1,5)) z(k,v) WHERE z.k=t.k) ignored,ROW_NUMBER() OVER () AS __producer_row FROM (VALUES (1)) t(k)) __aggregate_producer WHERE __aggregate_producer.k=a.k HAVING 1=0) FROM (VALUES (1)) a(k)'
                _,errors,_,_=client.query('PREPARE missing_having_witness(bigint,bigint) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                guards.append({'name':'input_predicate_witness_required','sql':body,'cpp':'0A000'})
                literal_inner=inner.replace('$1','-1').replace('$2','-1')
                body=f'SELECT a.k,(SELECT MAX({literal_inner})=MIN({literal_inner}) FROM {source} WHERE b.k=a.k HAVING FALSE) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                rows=check(body);assert rows==[['1',None],['2',None],['3',None],['4',None]],rows
                wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN 68' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                (root/'having-input.bound').write_text(wire);guards.append({'name':'false_having_owned_wire','bound':'having-input.bound'})
                query('CREATE SEQUENCE public.having_probe_calls')
                body=f"SELECT (SELECT MAX(CASE WHEN b.s=1 THEN {inner} ELSE nextval('public.having_probe_calls') END) FROM {source} WHERE b.k=a.k HAVING $3) FROM (VALUES (1)) a(k)"
                _,errors,_,_=client.query('PREPARE having_volatile(bigint,bigint,boolean) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='having_probe_calls'")==[[None]]
                guards.append({'name':'volatile_validation_retained','cpp':'0A000','sequence_untouched':True})
                body=f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k HAVING $3 OR COUNT(*)/$1>0) FROM (VALUES (1)) a(k)'
                _,errors,_,_=client.query('PREPARE having_or(bigint,bigint,boolean) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                guards.append({'name':'failable_mixed_having_rejected','cpp':'0A000'})
                if args.case in ('row-having-witness','row-having-input','mixed-having-control','mixed-aggregate-having'):
                    body=f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k HAVING CASE WHEN a.k=1 THEN COUNT(*)>1 ELSE FALSE END) FROM (VALUES (1)) a(k)'
                    _,errors,_,_=client.query('PREPARE having_case_gate(bigint,bigint,boolean) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                    guards.append({'name':'row_correlated_case_gate_rejected','sql':body,'cpp':'0A000'})
                query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id) ON business.items TO cspark_reader; GRANT SELECT(id,price) ON business.money TO cspark_reader; SET plan_cache_mode=force_generic_plan; SET ROLE cspark_reader')
                body='SELECT a.id,(SELECT MAX((SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2)) FROM business.items b WHERE b.id=a.id HAVING $3) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                query('PREPARE having_acl(bigint,bigint,boolean) AS '+body);rows=query('EXECUTE having_acl(-1,-1,FALSE)');assert rows==[['0',None],['1',None]],rows
                query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE having_acl(-1,-1,FALSE)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                query('RESET ROLE');guards.append({'name':'false_having_cached_rhs_revoke','cpp':'42501'})
                if args.case in ('row-having-input','row-having-witness'):
                    fixed=inner.replace('$1','NULL').replace('$2','0')
                    rows_source='(VALUES (1,FALSE),(1,NULL::boolean),(2,TRUE),(4,TRUE),(NULL::integer,TRUE)) a(k,flag)'
                    body=f'SELECT a.k,a.flag,(SELECT MAX({fixed}) FROM {source} WHERE b.k=a.k HAVING a.flag) FROM {rows_source} ORDER BY a.k,a.flag'
                    check(body);wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0]
                    assert 'CSPARK_LOCAL_PLAN 68' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                    (root/'row-having.bound').write_text(wire);guards.append({'name':'row_domains_owned_wire','bound':'row-having.bound'})
                    for materialization in ['', 'MATERIALIZED ']:
                        body=f'WITH a(k,flag) AS {materialization}(VALUES (1,FALSE),(1,NULL::boolean),(2,TRUE),(4,TRUE)) SELECT a.k,a.flag,(SELECT COUNT({fixed}) FROM {source} WHERE b.k=a.k HAVING a.flag) FROM a ORDER BY a.k,a.flag'
                        rows=check(body);guards.append({'name':'row_having_cte_'+('materialized' if materialization else 'inline'),'sql':body,'rows':rows})
                    body=f'SELECT a.k,a.flag,(SELECT MAX({fixed}) FROM {source} WHERE b.k=a.k HAVING a.flag) FROM {rows_source} GROUP BY ROLLUP(a.k,a.flag) ORDER BY a.k,a.flag'
                    rows=check(body);guards.append({'name':'row_having_after_rollup','sql':body,'rows':rows})
                    body=f'SELECT (SELECT MAX({literal_inner}) FROM {source} WHERE b.k=a.k HAVING a.flag) FROM {rows_source} WHERE FALSE'
                    assert check(body)==[];guards.append({'name':'row_having_empty_consumer','rows':[]})
                    body=f'SELECT a.k,CASE WHEN a.flag IS TRUE THEN (SELECT MAX({fixed}) FROM {source} WHERE b.k=a.k HAVING a.flag) ELSE 7 END FROM {rows_source} ORDER BY a.k,a.flag'
                    rows=check(body);guards.append({'name':'row_having_outer_case','sql':body,'rows':rows})
                    body=f'SELECT (SELECT COUNT(*) FROM {source} WHERE b.k=a.k HAVING a.flag LIMIT $3) FROM (VALUES (1,FALSE),(2,FALSE)) a(k,flag)'
                    query('PREPARE row_root_limit(bigint,bigint,bigint) AS '+body);oracle('PREPARE row_root_limit(bigint,bigint,bigint) AS '+body)
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for limit in ['-1','0','1','NULL']:
                            execute='EXECUTE row_root_limit(-1,-1,'+limit+')';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                            if pg_errors:assert pg_errors[0]['C']=='2201W' and errors and 'LIMIT must not be negative' in errors[0]['M'],(mode,limit,rows,errors,pg_errors)
                            else:assert not errors and rows==expected,(mode,limit,rows,errors,expected)
                            guards.append({'name':'root_limit_initialization','mode':mode,'limit':limit,'pg':pg_errors[0]['C'] if pg_errors else 'rows','rows':rows})
                    body=f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k HAVING a.k/$1>0) FROM (VALUES (1),(2)) a(k)'
                    _,errors,_,_=client.query('PREPARE row_failable_having(bigint,bigint) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                    guards.append({'name':'failable_outer_having_not_lifted','cpp':'0A000'})
                    for name,value,where in [
                        ('argument','MAX(1/b.s)','b.k=a.k'),
                        ('filter','MAX(b.s)','b.k=a.k AND b.s/$1>0'),
                    ]:
                        body=f'SELECT (SELECT {value} FROM (VALUES (1,0),(2,1)) b(k,s) WHERE {where} HAVING a.flag) FROM (VALUES (1,FALSE),(2,FALSE)) a(k,flag)'
                        _,errors,_,_=client.query('PREPARE row_failable_'+name+'(bigint) AS '+body);phase='PREPARE'
                        if not errors:rows,errors,_,_=client.query('EXECUTE row_failable_'+name+'(0)');phase='EXECUTE'
                        print('row failable producer '+name+' '+phase+' '+str(errors)+' rows='+str(rows),flush=True)
                        assert errors and errors[0]['C']=='0A000',(name,phase,rows,errors)
                        guards.append({'name':'failable_producer_'+name+'_not_lifted','sql':body,'phase':phase,'cpp':'0A000'})
                    query('GRANT SELECT(active) ON business.items TO cspark_reader; GRANT SELECT(price) ON business.money TO cspark_reader; SET plan_cache_mode=force_generic_plan; SET ROLE cspark_reader')
                    body='SELECT a.id,(SELECT MAX((SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2)) FROM business.items b WHERE b.id=a.id HAVING a.active) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    query('PREPARE row_having_acl(bigint,bigint) AS '+body);rows=query('EXECUTE row_having_acl(-1,-1)');assert rows==[['0',None],['1',None]],rows
                    query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                    rows,errors,_,_=client.query('EXECUTE row_having_acl(-1,-1)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                    query('RESET ROLE; GRANT SELECT(price) ON business.money TO cspark_reader; REVOKE SELECT(active) ON business.items FROM cspark_reader; SET ROLE cspark_reader')
                    rows,errors,_,_=client.query('EXECUTE row_having_acl(-1,-1)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                    query('RESET ROLE');guards.append({'name':'row_having_cached_value_and_predicate_revoke','cpp':'42501'})
                if args.case=='mixed-having-control':
                    body=f'SELECT a.k,(SELECT MAX({literal_inner}) FROM {source} WHERE b.k=a.k HAVING CASE WHEN FALSE THEN COUNT(*)>1 ELSE FALSE END) FROM (VALUES (1),(4)) a(k) ORDER BY a.k'
                    rows=check(body);assert rows==[['1',None],['4',None]],rows
                    wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0]
                    assert 'CSPARK_LOCAL_PLAN 68' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                    (root/'having-control.bound').write_text(wire);guards.append({'name':'mixed_case_literal_owned_wire','bound':'having-control.bound'})
                    query('GRANT SELECT(price) ON business.money TO cspark_reader; SET plan_cache_mode=force_custom_plan; SET ROLE cspark_reader')
                    body='SELECT a.id,(SELECT MAX((SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2)) FROM business.items b WHERE b.id=a.id HAVING CASE WHEN $3 THEN COUNT(*)>1 ELSE FALSE END) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    query('PREPARE having_case_acl(bigint,bigint,boolean) AS '+body);rows=query('EXECUTE having_case_acl(-1,-1,FALSE)');assert rows==[['0',None],['1',None]],rows
                    query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                    rows,errors,_,_=client.query('EXECUTE having_case_acl(-1,-1,FALSE)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                    query('RESET ROLE');guards.append({'name':'mixed_case_cached_rhs_revoke','cpp':'42501'})
                (root/('row-having-witness.json' if args.case=='row-having-witness' else 'having-input-witness.json' if args.case=='having-input-witness' else ('row-having-input-acceptance.json' if args.case in ('row-having-input','row-having-witness') else 'mixed-having-control-acceptance.json' if args.case=='mixed-having-control' else 'mixed-aggregate-having-acceptance.json' if args.case=='mixed-aggregate-having' else 'aggregate-having-input-acceptance.json'))).write_text(json.dumps({'results':results,'errors':failures,'guards':guards,'native_plans':native_plans},indent=2)+'\n')
                print('PASS aggregate HAVING input '+str(len(results))+' PG results and '+str(len(failures))+' errors and '+str(len(guards))+' guards',flush=True);return
            if args.case=='aggregate-result-control':
                results=[];failures=[];guards=[]
                inner='(SELECT c.v FROM (VALUES (1,7),(1,8),(2,NULL::integer)) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2)'
                limit='(SELECT c.v FROM (VALUES (1,9),(2,NULL::integer)) c(k,v) WHERE c.k=b.k LIMIT $1)'
                source='(VALUES (1,1),(1,2),(2,1),(3,1)) b(k,s)'
                for grouped in [False,True]:
                    group=' GROUP BY b.k' if grouped else ''
                    for name,value in [
                        ('searched',f'CASE WHEN $3 THEN 7 ELSE MAX({inner}) END'),
                        ('inverse',f'CASE WHEN $3 THEN MAX({inner}) ELSE 7 END'),
                        ('simple',f'CASE $3 WHEN TRUE THEN 7 ELSE MAX({inner}) END'),
                        ('multiple',f'CASE WHEN $3 THEN 7 ELSE CASE WHEN MAX({inner})=MIN({limit}) THEN 1 ELSE 0 END END'),
                        ('constant_coalesce',f'COALESCE(7,MAX({inner}))'),
                        ('strict_null',f'NULL::integer=MAX({inner})'),
                        ('mandatory_having',f'CASE WHEN $3 THEN 7 ELSE MAX({inner}) END'),
                    ]:
                        having=f' HAVING MAX({inner}) IS NULL OR COUNT(*)>0' if name=='mandatory_having' else ''
                        body=f'SELECT a.k,(SELECT {value} FROM {source} WHERE b.k=a.k{group}{having}) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                        sql='PREPARE aggregate_control(bigint,bigint,boolean) AS '+body;query(sql);oracle(sql)
                        for mode in ['force_custom_plan','force_generic_plan','force_custom_plan']:
                            query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                            for flag in ['TRUE','FALSE','NULL']:
                                for bounds in ['1,0','-1,-1']:
                                    execute='EXECUTE aggregate_control('+bounds+','+flag+')';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                    if pg_errors:
                                        state=pg_errors[0]['C'];assert state=='2201X' and errors and 'OFFSET must not be negative' in errors[0]['M'],(name,mode,grouped,flag,bounds,rows,errors,pg_errors)
                                        failures.append({'name':name,'mode':mode,'grouped':grouped,'flag':flag,'bounds':bounds,'sql':body,'pg':state,'cpp':errors[0]['C']})
                                    else:
                                        assert not errors and rows==expected,(name,mode,grouped,flag,bounds,rows,errors,expected)
                                        results.append({'name':name,'mode':mode,'grouped':grouped,'flag':flag,'bounds':bounds,'sql':body,'rows':rows})
                        query('DEALLOCATE aggregate_control');oracle('DEALLOCATE aggregate_control')
                body=f'SELECT a.k,(SELECT CASE WHEN TRUE THEN 7 ELSE MAX({inner.replace("$1","-1").replace("$2","-1")}) END FROM {source} WHERE b.k=a.k) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                rows=check(body);assert rows==[['1','7'],['2','7'],['3','7'],['4','7']],rows
                wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN 68' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                (root/'aggregate-control.bound').write_text(wire);guards.append({'name':'erased_owned_wire','rows':rows,'bound':'aggregate-control.bound'})
                query('CREATE SEQUENCE public.aggregate_control_calls')
                body=f"SELECT (SELECT CASE WHEN $3 THEN 7 ELSE MAX(CASE WHEN b.s=1 THEN {inner} ELSE nextval('public.aggregate_control_calls') END) END FROM {source} WHERE b.k=a.k) FROM (VALUES (1)) a(k)"
                _,errors,_,_=client.query('PREPARE volatile_control(bigint,bigint,boolean) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='aggregate_control_calls'")==[[None]]
                guards.append({'name':'volatile_validation_retained','sql':body,'cpp':'0A000','sequence_untouched':True})
                query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id) ON business.items TO cspark_reader; GRANT SELECT(id,price) ON business.money TO cspark_reader; SET plan_cache_mode=force_custom_plan; SET ROLE cspark_reader')
                body='SELECT a.id,(SELECT CASE WHEN $3 THEN 0.00::numeric(10,2) ELSE MAX((SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2)) END FROM business.items b WHERE b.id=a.id) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                query('PREPARE cached_control(bigint,bigint,boolean) AS '+body);rows=query('EXECUTE cached_control(-1,-1,TRUE)');assert len(rows)==2 and all(Decimal(row[1])==0 for row in rows),rows
                query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE cached_control(-1,-1,TRUE)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                query('RESET ROLE');guards.append({'name':'erased_cached_rhs_column_revoke','sql':body,'cpp':'42501'})
                (root/'aggregate-control-acceptance.json').write_text(json.dumps({'results':results,'errors':failures,'guards':guards},indent=2)+'\n')
                print('PASS aggregate result control '+str(len(results))+' PG results and '+str(len(failures))+' errors and '+str(len(guards))+' guards',flush=True);return
            if args.case=='multi-aggregate':
                results=[];failures=[]
                offset='(SELECT c.v FROM (VALUES (1,7),(1,8),(2,NULL::integer)) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2)'
                limit='(SELECT c.v FROM (VALUES (1,9),(2,NULL::integer)) c(k,v) WHERE c.k=b.k LIMIT $1)'
                source='(VALUES (1,1),(1,2),(1,3),(2,1),(3,1)) b(k,s)'
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    for grouped in [False,True]:
                        group=' GROUP BY b.k' if grouped else ''
                        for name,value in [
                            ('offset_first',f'MAX({offset})=MIN({limit})'),
                            ('limit_first',f'MIN({limit})=MAX({offset})'),
                            ('later_first_transition',f'MAX(CASE WHEN b.s=3 THEN {offset} ELSE 7 END)=MIN({limit})'),
                            ('filter_skips_first',f'MAX({offset}) FILTER (WHERE FALSE)=MIN({limit})'),
                            ('shared_input',f'MAX({offset})=MIN({offset})'),
                            ('four_aggregate_case',f'CASE WHEN MAX({offset})=MIN({limit}) THEN COUNT({limit}) ELSE COUNT({offset}) END'),
                        ]:
                            body=f'SELECT a.k,(SELECT {value} FROM {source} WHERE b.k=a.k{group}) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                            sql='PREPARE multiple_aggregate(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            for arguments in ['1,0','0,0','NULL,0','1,-1','-1,-1']:
                                execute='EXECUTE multiple_aggregate('+arguments+')';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                if pg_errors:
                                    state=pg_errors[0]['C'];message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                                    assert errors and message in errors[0]['M'],(name,mode,grouped,arguments,rows,errors,pg_errors)
                                    failures.append({'name':name,'mode':mode,'grouped':grouped,'sql':body,'arguments':arguments,'pg':state,'cpp':errors[0]['C']})
                                else:
                                    assert not errors and rows==expected,(name,mode,grouped,arguments,rows,errors,expected)
                                    results.append({'name':name,'mode':mode,'grouped':grouped,'sql':body,'arguments':arguments,'rows':rows})
                            query('DEALLOCATE multiple_aggregate');oracle('DEALLOCATE multiple_aggregate')
                        for name,output,having in [('having_offset_first',f'MAX({offset})',f'MIN({limit})>0'),('having_limit_first',f'MIN({limit})',f'MAX({offset})>0')]:
                            body=f'SELECT a.k,(SELECT {output} FROM {source} WHERE b.k=a.k{group} HAVING {having}) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                            sql='PREPARE multiple_having(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            for arguments in ['1,0','-1,-1']:
                                execute='EXECUTE multiple_having('+arguments+')';expected,pg_errors,_,_=oracle_client.query(execute);rows,errors,_,_=client.query(execute)
                                if pg_errors:
                                    state=pg_errors[0]['C'];message={'2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state];assert errors and message in errors[0]['M'],(name,mode,grouped,rows,errors,pg_errors)
                                    failures.append({'name':name,'mode':mode,'grouped':grouped,'sql':body,'arguments':arguments,'pg':state,'cpp':errors[0]['C']})
                                else:
                                    assert not errors and rows==expected,(name,mode,grouped,rows,errors,expected)
                                    results.append({'name':name,'mode':mode,'grouped':grouped,'sql':body,'arguments':arguments,'rows':rows})
                            query('DEALLOCATE multiple_having');oracle('DEALLOCATE multiple_having')
                decimal='1234567890123456789012345678.1234567890';adjacent='1234567890123456789012345678.1234567891'
                typed_offset=offset.replace('(1,7),(1,8),(2,NULL::integer)',f'(1,{decimal}::numeric(38,10)),(1,{adjacent}::numeric(38,10)),(2,NULL::numeric(38,10))')
                typed_limit=limit.replace('(1,9),(2,NULL::integer)',f'(1,{decimal}::numeric(38,10)),(2,NULL::numeric(38,10))')
                body=f'WITH d AS NOT MATERIALIZED (SELECT a.k,(SELECT MAX({typed_offset})=MIN({typed_limit}) FROM {source} WHERE b.k=a.k) AS "@aggregate-transition:-1000001" FROM (VALUES (1),(2),(3),(4)) a(k)) SELECT * FROM d ORDER BY k'
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    sql='PREPARE multiple_numeric(bigint,bigint) AS '+body;query(sql);oracle(sql)
                    for arguments in ['1,0','1,1','0,0']:
                        execute='EXECUTE multiple_numeric('+arguments+')';rows=query(execute);expected=oracle(execute);assert rows==expected,(mode,arguments,rows,expected)
                        assert rows[0][1]=={'1,0':'t','1,1':'f','0,0':None}[arguments],rows
                        results.append({'name':'numeric38_cte_alias','mode':mode,'sql':body,'arguments':arguments,'rows':rows})
                    query('DEALLOCATE multiple_numeric');oracle('DEALLOCATE multiple_numeric')
                portable=body.replace('$1','1').replace('$2','0');check(portable)
                wire=query('SELECT pg_catalog.cspark_compile('+literal(portable)+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN 68' in wire and '__cspark_deferred_error' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                (root/'multi-aggregate.bound').write_text(wire)
                (root/'multi-aggregate-acceptance.json').write_text(json.dumps({'results':results,'errors':failures},indent=2)+'\n')
                print('PASS multiple aggregate '+str(len(results))+' PG results and '+str(len(failures))+' errors',flush=True);return
            if args.case in ('nested-grouped-aggregate','nested-aggregate','nested-aggregate-audit'):
                probes=[];extra=[]
                grouping=' GROUP BY b.k' if args.case=='nested-grouped-aggregate' else ''
                inner='(SELECT c.v FROM (VALUES (1,7,1),(1,8,2),(2,NULL::integer,1)) c(k,v,s) WHERE c.k=b.k ORDER BY c.s LIMIT $1 OFFSET $2)'
                source='(VALUES (1,1),(1,2),(1,3),(2,1),(2,2),(3,1)) b(k,s)'
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    for name,value,having in [
                        ('max','MAX('+inner+')',''),('min','MIN('+inner+')',''),('count','COUNT('+inner+')',''),
                        ('filter_skip','MAX('+inner+') FILTER (WHERE FALSE)',''),
                        ('filter_row','MAX('+inner+') FILTER (WHERE b.s=1)',''),
                        ('filter_value','COUNT(*) FILTER (WHERE '+inner+'>0)',''),
                        ('case_after_aggregate','CASE WHEN MAX(b.s)>0 THEN 7 ELSE MAX('+inner+') END',''),
                        ('having','MAX('+inner+')',' HAVING COUNT(*)>1'),
                        ('having_value','COUNT(*)',' HAVING MAX('+inner+')>0'),
                    ]:
                        body=f'SELECT a.k,(SELECT {value} FROM {source} WHERE b.k=a.k{grouping}{having}) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                        sql='PREPARE aggregate_nested(bigint,bigint) AS '+body;oracle(sql);_,admission,_,_=client.query(sql)
                        if admission:assert admission[0]['C']=='0A000',(name,mode,admission)
                        if args.case!='nested-aggregate-audit':assert not admission,(name,mode,admission)
                        for arguments in ['1,0','0,0','NULL,0','1,-1','-1,0','-1,-1']:
                            execute='EXECUTE aggregate_nested('+arguments+')';expected,pg_errors,_,_=oracle_client.query(execute)
                            if pg_errors:assert pg_errors[0]['C'] in ('21000','2201X','2201W'),(name,mode,arguments,pg_errors)
                            if admission:rows=[];errors=admission;phase='PREPARE'
                            else:rows,errors,_,_=client.query(execute);phase='EXECUTE'
                            if not admission:
                                if pg_errors:
                                    state=pg_errors[0]['C'];message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                                    assert errors and message in errors[0]['M'],(name,mode,arguments,rows,errors,pg_errors)
                                else:assert not errors and rows==expected,(name,mode,arguments,rows,errors,expected)
                            probes.append({'name':name,'mode':mode,'sql':body,'arguments':arguments,'phase':phase,'cpp_rows':rows,'cpp_errors':errors,'pg_rows':expected,'pg_errors':pg_errors})
                        if not admission:query('DEALLOCATE aggregate_nested')
                        oracle('DEALLOCATE aggregate_nested')
                if args.case!='nested-aggregate-audit':
                    limit_only='(SELECT c.v FROM (VALUES (1,7)) c(k,v) WHERE c.k=b.k LIMIT $1)'
                    duplicate='(SELECT c.v FROM (VALUES (1,7),(1,8)) c(k,v) WHERE c.k=b.k)'
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for name,value,domain,filtering,having,state in [
                            ('limit_before_offset',f'CASE WHEN b.s=1 THEN {limit_only} ELSE {inner} END','(VALUES (1,1),(1,2),(1,3))','','','2201W'),
                            ('offset_before_limit',f'CASE WHEN b.s=1 THEN {limit_only} ELSE {inner} END','(VALUES (1,3),(1,2),(1,1))','','','2201X'),
                            ('card_before_offset',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {inner} END','(VALUES (1,1),(1,2),(1,3))','','','21000'),
                            ('filter_skips_first',f'CASE WHEN b.s=1 THEN {limit_only} ELSE {inner} END','(VALUES (1,1),(1,2),(1,3))',' FILTER (WHERE b.s>1)','','2201X'),
                            ('filter_null',inner,'(VALUES (1,1),(1,2))',' FILTER (WHERE NULL)','','result'),
                            ('having_does_not_hide_input',inner,'(VALUES (1,1),(1,2))','',' HAVING COUNT(*)>10','2201X'),
                            ('argument_case_skip',f'CASE WHEN b.s>0 THEN 7 ELSE {inner} END','(VALUES (1,1),(1,2))','','','result'),
                        ]:
                            body=f'SELECT (SELECT MAX({value}){filtering} FROM {domain} b(k,s) WHERE b.k=a.k{grouping}{having}) FROM (VALUES (1)) a(k)'
                            sql='PREPARE aggregate_order(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            rows,errors,_,_=client.query('EXECUTE aggregate_order(-1,-1)');expected,pg_errors,_,_=oracle_client.query('EXECUTE aggregate_order(-1,-1)')
                            if state=='result':assert not errors and not pg_errors and rows==expected,(name,mode,rows,errors,expected,pg_errors)
                            else:
                                message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                                assert pg_errors and pg_errors[0]['C']==state and errors and message in errors[0]['M'],(name,mode,rows,errors,pg_errors)
                            extra.append({'name':name,'mode':mode,'sql':body,'cpp_rows':rows,'cpp_errors':errors,'pg_rows':expected,'pg_errors':pg_errors});query('DEALLOCATE aggregate_order');oracle('DEALLOCATE aggregate_order')
                        decimal='1234567890123456789012345678.1234567890'
                        typed=inner.replace('(1,7,1),(1,8,2),(2,NULL::integer,1)',f'(1,{decimal}::numeric(38,10),1),(1,{decimal}::numeric(38,10),2),(2,NULL::numeric(38,10),1)')
                        body=f'WITH d AS NOT MATERIALIZED (SELECT a.k,(SELECT MIN({typed}) FROM {source} WHERE b.k=a.k{grouping}) v FROM (VALUES (1),(2),(3),(4)) a(k)) SELECT k,v,v={decimal}::numeric(38,10),v=1234567890123456789012345678.1234567891::numeric(38,10) FROM d ORDER BY k'
                        sql='PREPARE aggregate_numeric(bigint,bigint) AS '+body;query(sql);oracle(sql)
                        for arguments in ['1,0','1,1','0,0']:
                            execute='EXECUTE aggregate_numeric('+arguments+')';rows=query(execute);expected=oracle(execute);assert rows==expected,(mode,execute,rows,expected)
                            extra.append({'name':'numeric38_cte','mode':mode,'sql':body,'arguments':arguments,'rows':rows})
                        query('DEALLOCATE aggregate_numeric');oracle('DEALLOCATE aggregate_numeric')
                    if grouping:
                        body=f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k GROUP BY b.k,b.s) FROM (VALUES (1)) a(k)'
                        _,errors,_,_=client.query('PREPARE unfixed_aggregate(bigint,bigint) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                        extra.append({'name':'unfixed_group_key','sql':body,'gate':errors[0]['C']})
                    body=f'SELECT a.k,(SELECT MAX({inner.replace("$1","1").replace("$2","0")}) FROM {source} WHERE b.k=a.k{grouping}) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                    check(body);wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0]
                    assert 'CSPARK_LOCAL_PLAN 68' in wire and '__cspark_deferred_error' in wire,wire
                    (root/'nested-aggregate.bound').write_text(wire);extra.append({'name':'owned_wire','bound':'nested-aggregate.bound'})
                    query('CREATE SEQUENCE public.aggregate_probe_calls')
                    for name,body in [
                        ('volatile',f"SELECT (SELECT MAX(CASE WHEN b.s=1 THEN {inner} ELSE nextval('public.aggregate_probe_calls') END) FROM {source} WHERE b.k=a.k{grouping}) FROM (VALUES (1)) a(k)"),
                        ('unproved_result_arithmetic',f'SELECT (SELECT MAX({inner})+COUNT({inner}) FROM {source} WHERE b.k=a.k{grouping}) FROM (VALUES (1)) a(k)'),
                        ('failable_parameter_having',f'SELECT (SELECT MAX({inner}) FROM {source} WHERE b.k=a.k{grouping} HAVING $3 OR COUNT(*)/$1>0) FROM (VALUES (1)) a(k)'),
                    ]:
                        types='bigint,bigint,boolean' if name=='failable_parameter_having' else 'bigint,bigint'
                        _,errors,_,_=client.query('PREPARE aggregate_gate('+types+') AS '+body);assert errors and errors[0]['C']=='0A000',(name,errors)
                        extra.append({'name':name,'sql':body,'gate':errors[0]['C']})
                    assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='aggregate_probe_calls'")==[[None]]
                    query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id) ON business.items TO cspark_reader; GRANT SELECT(id,price) ON business.money TO cspark_reader; SET plan_cache_mode=force_generic_plan; SET ROLE cspark_reader')
                    body='SELECT a.id,(SELECT MAX((SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2)) FROM business.items b WHERE b.id=a.id'+(' GROUP BY b.id' if grouping else '')+') FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    query('PREPARE aggregate_acl(bigint,bigint) AS '+body);rows=query('EXECUTE aggregate_acl(1,0)');assert rows==[['0',None],['1','12.34']],rows
                    query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                    rows,errors,_,_=client.query('EXECUTE aggregate_acl(0,0)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                    query('RESET ROLE');extra.append({'name':'cached_rhs_column_revoke','cpp':'42501'})
                filename='nested-grouped-aggregate-acceptance.json' if grouping else 'nested-aggregate-acceptance.json' if args.case=='nested-aggregate' else 'nested-aggregate-audit.json'
                (root/filename).write_text(json.dumps({'probes':probes,'extra':extra},indent=2)+'\n')
                print(('PASS' if args.case!='nested-aggregate-audit' else 'AUDIT')+' nested aggregate '+str(len(probes))+' PG comparisons; '+str(sum(p['phase']=='PREPARE' for p in probes))+' admission gaps; '+str(len(extra))+' extra checks',flush=True);return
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
            if args.case=='deferred-error':
                results=[]
                messages={1:'scalar subquery returned more than one row',2:'OFFSET must not be negative',3:'LIMIT must not be negative',-1:'invalid deferred error state',4:'invalid deferred error state',None:'invalid deferred error state'}
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode)
                    query('PREPARE guarded_error(integer,bigint) AS VALUES (pg_catalog.cspark_deferred_error($1,COALESCE($2,4)))')
                    for value in ['7','NULL','-8']:
                        sql=f'EXECUTE guarded_error({value},0)';rows=query(sql);assert rows==[[None if value=='NULL' else value]],(sql,rows);results.append({'mode':mode,'sql':sql,'rows':rows})
                    for code,message in messages.items():
                        sql='EXECUTE guarded_error(NULL,'+('NULL' if code is None else str(code))+')';rows,errors,_,_=client.query(sql)
                        assert not rows and errors and message in errors[0]['M'],(sql,rows,errors)
                        results.append({'mode':mode,'sql':sql,'error':errors[0]['C'],'message':message})
                    query('DEALLOCATE guarded_error')
                for sql,wanted in [
                    ('VALUES (CASE WHEN TRUE THEN 7 ELSE pg_catalog.cspark_deferred_error(9,2) END)',[['7']]),
                    ('SELECT pg_catalog.cspark_deferred_error(id,2) FROM business.items WHERE id<0',[]),
                    ('VALUES (pg_catalog.cspark_deferred_error(7,0)),(pg_catalog.cspark_deferred_error(8,3)) LIMIT 1',[['7']]),
                    ('VALUES (pg_catalog.cspark_deferred_error(NULL::integer,2)) LIMIT 0',[]),
                    ("VALUES (pg_catalog.cspark_deferred_error(1234567890123456789012345678.1234567890::numeric(38,10),0)=1234567890123456789012345678.1234567890::numeric(38,10))",[['t']]),
                    ('SELECT pg_catalog.cspark_deferred_error(id,CASE WHEN id>0 THEN 2::bigint ELSE 0::bigint END) FROM business.items ORDER BY id LIMIT 1',[['0']]),
                ]:
                    rows=query(sql);assert rows==wanted,(sql,rows,wanted);results.append({'sql':sql,'rows':rows})
                wire=query('SELECT pg_catalog.cspark_compile('+literal('VALUES (pg_catalog.cspark_deferred_error(7,0))')+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN 68' in wire and '__cspark_deferred_error' in wire,wire
                (root/'deferred-error.bound').write_text(wire)
                query('CREATE ROLE cspark_reader; SET ROLE cspark_reader; PREPARE reader_error AS VALUES (pg_catalog.cspark_deferred_error(7,0))');assert query('EXECUTE reader_error')==[['7']]
                query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.cspark_deferred_error(anyelement,bigint) FROM PUBLIC; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE reader_error');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                results.append({'cached_revoke':'42501'});query('RESET ROLE')
                (root/'deferred-error-acceptance.json').write_text(json.dumps({'checks':results},indent=2)+'\n')
                print('PASS deferred error '+str(len(results))+' result/error/demand/cache checks',flush=True);return
            if args.case in ('nested-slice-sort','nested-slice-order','nested-slice','nested-slice-audit'):
                probes=[]
                inner='(SELECT c.v FROM (VALUES (1,7,1),(1,8,2),(2,NULL::integer,1)) c(k,v,s) WHERE c.k=b.k ORDER BY c.s LIMIT $1 OFFSET $2)'
                shapes=[('direct',inner),('case_unread','CASE WHEN b.k>0 THEN 7 ELSE '+inner+' END'),('coalesce_unread','COALESCE(b.k,'+inner+')'),('boolean_unread','b.k>0 OR '+inner+'>0'),('case_demand','CASE WHEN b.k=1 THEN '+inner+' ELSE 7 END')]
                if args.case in ('nested-slice-order','nested-slice-sort'):shapes=[]
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                    for name,value in shapes:
                        for domain in ['single','multiple','empty']:
                            middle={'single':'(VALUES (1),(2),(3))','multiple':'(VALUES (1),(1),(2),(3))','empty':'(SELECT 1 WHERE FALSE)'}[domain]
                            body=f'SELECT a.k,(SELECT {value} FROM {middle} b(k) WHERE b.k=a.k) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k'
                            sql='PREPARE nested_probe(bigint,bigint) AS '+body;oracle(sql);_,admission,_,_=client.query(sql)
                            for arguments in ['1,0','NULL,0','0,0','-1,0','1,-1','-1,-1']:
                                execute='EXECUTE nested_probe('+arguments+')';expected,pg_errors,_,_=oracle_client.query(execute)
                                demanded=name in ('direct','case_demand')
                                expected_state=None
                                if domain!='empty':
                                    if demanded and arguments in ('1,-1','-1,-1'):expected_state='2201X'
                                    elif demanded and arguments=='-1,0':expected_state='2201W'
                                    elif domain=='multiple' or (demanded and arguments=='NULL,0'):expected_state='21000'
                                assert (pg_errors[0]['C'] if pg_errors else None)==expected_state,(name,domain,arguments,pg_errors,expected_state)
                                if admission:rows=[];errors=admission
                                else:rows,errors,_,_=client.query(execute)
                                if args.case=='nested-slice':
                                    assert not admission,(body,admission)
                                    if pg_errors:
                                        message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[pg_errors[0]['C']]
                                        assert errors and message in errors[0]['M'],(body,arguments,rows,errors,pg_errors)
                                    else:assert not errors and rows==expected,(body,arguments,rows,errors,expected)
                                elif not errors and not pg_errors:assert rows==expected,(body,arguments,rows,expected)
                                probes.append({'mode':mode,'shape':name,'domain':domain,'arguments':arguments,'sql':body,'stage':'PREPARE' if admission else 'EXECUTE','rows':rows,'errors':errors,'pg_rows':expected,'pg_errors':pg_errors})
                            oracle('DEALLOCATE nested_probe')
                            if not admission:query('DEALLOCATE nested_probe')
                order_checks=[]
                if args.case!='nested-slice-audit':
                    duplicate='(SELECT c.v FROM (VALUES (1,7),(1,8)) c(k,v) WHERE c.k=b.k)'
                    sliced='(SELECT c.v FROM (VALUES (1,7)) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2)'
                    limit_error='(SELECT c.v FROM (VALUES (1,7)) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET 0)'
                    offset_error='(SELECT c.v FROM (VALUES (1,7)) c(k,v) WHERE c.k=b.k LIMIT 1 OFFSET $2)'
                    cases=[
                        ('card_before_offset',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {sliced} END','ASC','21000'),
                        ('offset_before_card',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {sliced} END','DESC','2201X'),
                        ('third_row_not_requested',f'CASE WHEN b.s=3 THEN {sliced} ELSE 7 END','ASC','21000'),
                        ('second_row_requested',f'CASE WHEN b.s=2 THEN {sliced} ELSE 7 END','ASC','2201X'),
                        ('limit_before_offset',f'CASE WHEN b.s=1 THEN {limit_error} ELSE {offset_error} END','ASC','2201W'),
                        ('offset_before_limit',f'CASE WHEN b.s=1 THEN {limit_error} ELSE {offset_error} END','DESC','2201X'),
                        ('coalesce_first_error',f'COALESCE({limit_error},{offset_error})','ASC','2201W'),
                        ('simple_case_argument_error',f'CASE {limit_error} WHEN {offset_error} THEN 7 ELSE 9 END','ASC','2201W'),
                    ]
                    if args.case=='nested-slice-sort':cases=[]
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for name,value,direction,expected_state in cases:
                            middle='(VALUES (1,1),(1,2),(1,3))' if direction=='ASC' else '(VALUES (1,3),(1,2),(1,1))'
                            body=f'SELECT (SELECT {value} FROM {middle} b(k,s) WHERE b.k=a.k) FROM (VALUES (1)) a(k)'
                            sql='PREPARE order_probe(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            rows,errors,_,_=client.query('EXECUTE order_probe(-1,-1)');pg_rows,pg_errors,_,_=oracle_client.query('EXECUTE order_probe(-1,-1)')
                            message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[expected_state]
                            assert pg_errors and pg_errors[0]['C']==expected_state and errors and message in errors[0]['M'],(name,mode,rows,errors,pg_rows,pg_errors)
                            order_checks.append({'name':name,'mode':mode,'sql':body,'cpp':errors[0]['C'],'pg':expected_state});query('DEALLOCATE order_probe');oracle('DEALLOCATE order_probe')
                extra_checks=[]
                if args.case not in ('nested-slice-audit','nested-slice-sort'):
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        number='1234567890123456789012345678.1234567890::numeric(38,10)'
                        scalar=f'(SELECT c.v FROM (VALUES (1,{number}),(2,NULL::numeric(38,10))) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2)'
                        nested=f'(SELECT {scalar} FROM (VALUES (1),(2),(3)) b(k) WHERE b.k=a.k)'
                        neighbor='1234567890123456789012345678.1234567891::numeric(38,10)'
                        body=f'SELECT a.k,{nested} IS NOT DISTINCT FROM CASE WHEN a.k=1 THEN {number} ELSE NULL::numeric(38,10) END,{nested} IS DISTINCT FROM {neighbor} FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k'
                        sql='PREPARE numeric_probe(bigint,bigint) AS '+body;query(sql);oracle(sql);rows=check('EXECUTE numeric_probe(1,0)');assert rows==[['1','t','t'],['2','t','t'],['3','t','t']],rows
                        extra_checks.append({'name':'numeric38_last_digit','mode':mode,'sql':body,'rows':rows});query('DEALLOCATE numeric_probe');oracle('DEALLOCATE numeric_probe')
                        for depth in [3,4]:
                            value=inner
                            for layer in range(depth-1):
                                alias='b' if layer==0 else f'n{layer}';parent=f'n{layer+1}' if layer<depth-2 else 'a'
                                value=f'(SELECT {value} FROM (VALUES (1),(2),(3)) {alias}(k) WHERE {alias}.k={parent}.k)'
                            body=f'SELECT a.k,{value} FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k'
                            sql='PREPARE depth_probe(bigint,bigint) AS '+body;query(sql);oracle(sql);rows=check('EXECUTE depth_probe(1,0)');extra_checks.append({'depth':depth,'mode':mode,'rows':rows,'sql':body})
                            rows,errors,_,_=client.query('EXECUTE depth_probe(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE depth_probe(-1,-1)')
                            assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='2201X',(depth,mode,rows,errors,pg_errors)
                            extra_checks.append({'depth':depth,'mode':mode,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']});query('DEALLOCATE depth_probe');oracle('DEALLOCATE depth_probe')
                    body='SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id LIMIT $1 OFFSET $2) FROM business.items b WHERE b.id=a.id) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    sql='PREPARE mapped_probe(bigint,bigint) AS '+body;query(sql);oracle(sql.replace('business.items','items'));rows=check('EXECUTE mapped_probe(1,0)');extra_checks.append({'name':'mapped','sql':body,'rows':rows});query('DEALLOCATE mapped_probe');oracle('DEALLOCATE mapped_probe')
                    query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id,amount) ON business.items TO cspark_reader; SET ROLE cspark_reader')
                    query('PREPARE cached_nested(bigint,bigint) AS '+body);query('EXECUTE cached_nested(1,0)')
                    query('RESET ROLE; REVOKE SELECT(amount) ON business.items FROM cspark_reader; SET ROLE cspark_reader')
                    rows,errors,_,_=client.query('EXECUTE cached_nested(0,0)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                    extra_checks.append({'name':'cached_rhs_revoke_limit_zero','cpp':errors[0]['C']});query('RESET ROLE')
                rejected=[];sort_checks=[]
                if args.case!='nested-slice-audit':
                    sorted_cases=[
                        ('sort_projection_before_desc',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {sliced} END','(VALUES (1,1),(1,2),(1,3))','b.s DESC','21000'),
                        ('sort_projection_before_asc',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {sliced} END','(VALUES (1,1),(1,2),(1,3))','b.s ASC','21000'),
                        ('sort_third_row_demanded',f'CASE WHEN b.s=3 THEN {sliced} ELSE 7 END','(VALUES (1,1),(1,2),(1,3))','b.s DESC','2201X'),
                        ('sort_first_limit_wins',f'CASE WHEN b.s=1 THEN {limit_error} ELSE {offset_error} END','(VALUES (1,1),(1,2),(1,3))','b.s DESC','2201W'),
                        ('sort_reverse_producer',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {sliced} END','(VALUES (1,3),(1,2),(1,1))','b.s ASC','2201X'),
                        ('constant_order_streams_two',f'CASE WHEN b.s=3 THEN {sliced} ELSE 7 END','(VALUES (1,1),(1,2),(1,3))','b.k','21000'),
                        ('sort_value_error',f'CASE WHEN b.s=1 THEN {duplicate} ELSE {sliced} END','(VALUES (1,1),(1,2),(1,3))','1','21000'),
                        ('marker_alias_collision',f'CASE WHEN b.s=3 THEN {sliced} ELSE 7 END','(VALUES (1,1),(1,2),(1,3))','b.s DESC','2201X'),
                    ]
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for name,value,middle,ordering,expected_state in sorted_cases:
                            body=f'SELECT (SELECT {value} FROM {middle} b(k,s) WHERE b.k=a.k ORDER BY {ordering}) FROM (VALUES (1)) a(k)'
                            if name=='marker_alias_collision':body=f'SELECT (SELECT {value} FROM {middle} b(k,s) WHERE b.k=a.k ORDER BY {ordering}) AS "__cspark_sort_demand_1",(SELECT 1 AS "__cspark_sort_demand_1") FROM (VALUES (1)) a(k)'
                            sql='PREPARE sorted_error_probe(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            rows,errors,_,_=client.query('EXECUTE sorted_error_probe(-1,-1)');pg_rows,pg_errors,_,_=oracle_client.query('EXECUTE sorted_error_probe(-1,-1)')
                            message={'21000':'more than one row','2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[expected_state]
                            assert pg_errors and pg_errors[0]['C']==expected_state and errors and message in errors[0]['M'],(name,mode,rows,errors,pg_rows,pg_errors)
                            sort_checks.append({'name':name,'mode':mode,'sql':body,'cpp':errors[0]['C'],'pg':expected_state});query('DEALLOCATE sorted_error_probe');oracle('DEALLOCATE sorted_error_probe')
                dynamic_sort_checks=[]
                sort_results=[]
                if args.case!='nested-slice-audit':
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for empty in [False,True]:
                            suffix=' AND FALSE' if empty else ''
                            body=f'SELECT a.k,(SELECT {sliced} FROM (VALUES (1,1),(2,2),(3,3)) b(k,s) WHERE b.k=a.k{suffix} ORDER BY b.s DESC) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                            sql='PREPARE sort_result(bigint,bigint) AS '+body;query(sql);oracle(sql)
                            for args_text in ['1,0','0,0','NULL,0']+(['-1,-1'] if empty else []):
                                rows=check('EXECUTE sort_result('+args_text+')');sort_results.append({'mode':mode,'sql':body,'arguments':args_text,'rows':rows})
                            query('DEALLOCATE sort_result');oracle('DEALLOCATE sort_result')
                        body='WITH rhs AS MATERIALIZED (SELECT * FROM (VALUES (1,7),(2,NULL::integer)) c(k,v)) SELECT a.k,(SELECT (SELECT c.v FROM rhs c WHERE c.k=b.k LIMIT $1 OFFSET $2) FROM (VALUES (1,1),(2,2),(3,3)) b(k,s) WHERE b.k=a.k ORDER BY b.s DESC) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                        sql='PREPARE sort_cte(bigint,bigint) AS '+body;query(sql);oracle(sql);rows=check('EXECUTE sort_cte(1,0)');sort_results.append({'mode':mode,'sql':body,'rows':rows});query('DEALLOCATE sort_cte');oracle('DEALLOCATE sort_cte')
                        number='1234567890123456789012345678.1234567890::numeric(38,10)';neighbor='1234567890123456789012345678.1234567891::numeric(38,10)'
                        value=f'(SELECT (SELECT c.v FROM (VALUES (1,{number}),(2,NULL::numeric(38,10))) c(k,v) WHERE c.k=b.k LIMIT $1 OFFSET $2) FROM (VALUES (1,1),(2,2),(3,3)) b(k,s) WHERE b.k=a.k ORDER BY b.s DESC)'
                        body=f'SELECT a.k,{value} IS NOT DISTINCT FROM CASE WHEN a.k=1 THEN {number} ELSE NULL::numeric(38,10) END,{value} IS DISTINCT FROM {neighbor} FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k'
                        sql='PREPARE sort_numeric(bigint,bigint) AS '+body;query(sql);oracle(sql);rows=check('EXECUTE sort_numeric(1,0)');assert rows==[['1','t','t'],['2','t','t'],['3','t','t']],rows
                        sort_results.append({'mode':mode,'name':'numeric38_last_digit','sql':body,'rows':rows});query('DEALLOCATE sort_numeric');oracle('DEALLOCATE sort_numeric')
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        producer=f'SELECT a.k,(SELECT {sliced} FROM (VALUES (1,1),(2,2),(3,3)) b(k,s) WHERE b.k=a.k ORDER BY b.s DESC) AS v FROM (VALUES (1),(2),(3),(4)) a(k)'
                        for projection,args_text in [('k,v,v','1,0'),('k,CASE WHEN k>0 THEN 7 ELSE v END','-1,-1')]:
                            body=f'WITH x AS NOT MATERIALIZED ({producer}) SELECT {projection} FROM x ORDER BY k'
                            sql='PREPARE sort_inline(bigint,bigint) AS '+body;query(sql);oracle(sql);rows=check('EXECUTE sort_inline('+args_text+')')
                            sort_results.append({'mode':mode,'name':'inline_projection_copy','sql':body,'arguments':args_text,'rows':rows});query('DEALLOCATE sort_inline');oracle('DEALLOCATE sort_inline')
                    dynamic_value=f'CASE WHEN b.s=3 THEN {sliced} ELSE 7 END'
                    body=f'SELECT (SELECT {dynamic_value} FROM (VALUES (1,1),(1,2),(1,3)) b(k,s) WHERE b.k=a.k ORDER BY CASE WHEN $3 THEN b.s ELSE b.k END) FROM (VALUES (1)) a(k)'
                    query('PREPARE dynamic_sort(bigint,bigint,boolean) AS '+body);oracle('PREPARE dynamic_sort(bigint,bigint,boolean) AS '+body)
                    for mode in ['force_custom_plan','force_generic_plan','force_custom_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        for flag in ['TRUE','FALSE','NULL','TRUE','FALSE']:
                            sql=f'EXECUTE dynamic_sort(-1,-1,{flag})';rows,errors,_,_=client.query(sql);pg_rows,pg_errors,_,_=oracle_client.query(sql)
                            state='2201X' if mode=='force_generic_plan' or flag=='TRUE' else '21000';message='OFFSET must not be negative' if state=='2201X' else 'more than one row'
                            assert pg_errors and pg_errors[0]['C']==state and errors and message in errors[0]['M'],(mode,flag,rows,errors,pg_rows,pg_errors)
                            dynamic_sort_checks.append({'mode':mode,'flag':flag,'sql':body,'cpp':errors[0]['C'],'pg':state})
                    query('DEALLOCATE dynamic_sort');oracle('DEALLOCATE dynamic_sort')
                    for mode in ['force_custom_plan','force_generic_plan']:
                        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
                        value=f'(SELECT {dynamic_value} FROM (VALUES (1,1),(1,2),(1,3)) b(k,s) WHERE b.k=a.k ORDER BY b.s DESC)'
                        for body,wanted in [
                            (f'SELECT CASE WHEN TRUE THEN 7 ELSE {value} END FROM (VALUES (1)) a(k)',[['7']]),
                            (f'SELECT {value} FROM (VALUES (1)) a(k) LIMIT 0',[]),
                        ]:
                            sql='PREPARE skipped_sort(bigint,bigint) AS '+body;query(sql);oracle(sql);rows=check('EXECUTE skipped_sort(-1,-1)');assert rows==wanted,(body,rows)
                            sort_results.append({'mode':mode,'name':'undemanded_sort','sql':body,'rows':rows});query('DEALLOCATE skipped_sort');oracle('DEALLOCATE skipped_sort')

                    constant=sliced.replace('$1','-1').replace('$2','-1')
                    body=f'SELECT a.k,(SELECT CASE WHEN b.s>0 THEN 7 ELSE {constant} END FROM (VALUES (1,1),(2,2),(3,3)) b(k,s) WHERE b.k=a.k ORDER BY b.s DESC) FROM (VALUES (1),(2),(3),(4)) a(k) ORDER BY a.k'
                    rows=check(body);assert rows==[['1','7'],['2','7'],['3','7'],['4',None]],rows
                    wire=query('SELECT pg_catalog.cspark_compile('+literal(body)+')')[0][0]
                    assert 'CSPARK_LOCAL_PLAN 68' in wire and '__cspark_deferred_error' in wire and 'cspark_sort_demand' not in wire and '{QUERY' not in wire,wire
                    (root/'sort-demand-portable.bound').write_text(wire);sort_results.append({'name':'portable_owned_sort_demand','sql':body,'rows':rows,'bound':'sort-demand-portable.bound'})
                    query('CREATE SEQUENCE public.sort_probe_calls')
                    body=f"SELECT (SELECT CASE WHEN b.s=1 THEN {sliced} ELSE nextval('public.sort_probe_calls') END FROM (VALUES (1,1),(1,2)) b(k,s) WHERE b.k=a.k ORDER BY b.s) FROM (VALUES (1)) a(k)"
                    _,errors,_,_=client.query('PREPARE sort_volatile(bigint,bigint) AS '+body);assert errors and errors[0]['C']=='0A000',errors
                    assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='sort_probe_calls'")==[[None]]
                    rejected.append({'sql':body,'cpp':errors[0]['C'],'volatile_sequence_untouched':True})
                    if not query("SELECT 1 FROM pg_catalog.pg_roles WHERE rolname='cspark_reader'"):query('CREATE ROLE cspark_reader')
                    query('SET plan_cache_mode=force_generic_plan; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id,amount) ON business.items TO cspark_reader; GRANT SELECT(id,price) ON business.money TO cspark_reader; SET ROLE cspark_reader')
                    body='SELECT a.id,(SELECT (SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2) FROM business.items b WHERE b.id=a.id ORDER BY b.amount) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    query('PREPARE sort_reader(bigint,bigint) AS '+body);rows=query('EXECUTE sort_reader(1,0)');assert rows==[['0',None],['1','12.34']],rows
                    sort_results.append({'name':'reader_generated_private_metadata','sql':body,'rows':rows});query('DEALLOCATE sort_reader')
                    body='SELECT a.id,(SELECT (SELECT c.price FROM business.money c WHERE c.id=b.id LIMIT $1 OFFSET $2) FROM business.items b WHERE b.id=a.id AND FALSE ORDER BY b.id) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                    query('PREPARE sort_empty_acl(bigint,bigint) AS '+body);assert query('EXECUTE sort_empty_acl(-1,-1)')==[['0',None],['1',None]]
                    query('RESET ROLE; REVOKE SELECT(price) ON business.money FROM cspark_reader; SET ROLE cspark_reader')
                    rows,errors,_,_=client.query('EXECUTE sort_empty_acl(-1,-1)');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
                    rejected.append({'sql':body,'cpp':errors[0]['C'],'empty_rhs_column_acl_retained':True});query('RESET ROLE')
                    query('SET ROLE cspark_reader');_,errors,_,_=client.query("VALUES (pg_catalog.cspark_sort_demand('not a query snapshot','label'))")
                    assert errors and errors[0]['C']=='42501',errors;rejected.append({'private_sort_binding_exec_denied':errors[0]['C']});query('RESET ROLE')


                filename='nested-slice-acceptance.json' if args.case in ('nested-slice','nested-slice-order','nested-slice-sort') else 'nested-slice-audit.json'
                (root/filename).write_text(json.dumps({'probes':probes,'order_checks':order_checks,'extra_checks':extra_checks,'rejected':rejected,'sort_checks':sort_checks,'sort_results':sort_results,'dynamic_sort_checks':dynamic_sort_checks},indent=2)+'\n')
                print(('PASS' if args.case in ('nested-slice','nested-slice-order','nested-slice-sort') else 'AUDIT')+' nested slice '+str(len(probes))+' probes, '+str(len(order_checks))+' order checks, '+str(len(extra_checks))+' extra checks and '+str(len(rejected))+' gates, '+str(len(sort_checks))+' sort checks and '+str(len(sort_results))+' sort results, '+str(len(dynamic_sort_checks))+' dynamic sort checks',flush=True);return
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
            if args.case=='slice-guard':
                results=[]
                for mode in ['force_custom_plan','force_generic_plan']:
                    query('SET plan_cache_mode='+mode)
                    query('PREPARE checked_slice(integer,bigint,bigint) AS VALUES (pg_catalog.cspark_slice_bounds($1,$2,$3))')
                    for value,limit,offset in [('7','NULL','NULL'),('NULL','1','0'),('-8','0','2'),('9','100','0'),('11','NULL','3'),('12','4','NULL')]:
                        sql=f'EXECUTE checked_slice({value},{limit},{offset})';rows,errors,_,_=client.query(sql)
                        expected=[[None if value=='NULL' else value]];assert not errors and rows==expected,(sql,rows,errors)
                        results.append({'mode':mode,'sql':sql,'rows':rows})
                    for limit,offset,part in [('-1','0','LIMIT'),('0','-1','OFFSET'),('-1','-1','OFFSET')]:
                        sql=f'EXECUTE checked_slice(NULL,{limit},{offset})';rows,errors,_,_=client.query(sql)
                        assert errors and errors[0]['C']=='XX000' and part+' must not be negative' in errors[0]['M'],(sql,rows,errors)
                        results.append({'mode':mode,'sql':sql,'error':errors[0]['C'],'message':part})
                    query('DEALLOCATE checked_slice')
                query('SET plan_cache_mode=auto')
                for sql,expected in [
                    ('VALUES (CASE WHEN TRUE THEN 7 ELSE pg_catalog.cspark_slice_bounds(9,-1,-1) END)',[['7']]),
                    ('SELECT pg_catalog.cspark_slice_bounds(id,-1,-1) FROM business.items WHERE id<0',[]),
                    ('SELECT pg_catalog.cspark_slice_bounds(id,CASE WHEN id>0 THEN -1 ELSE 1 END,0) FROM business.items ORDER BY id LIMIT 1',[['0']]),
                    ('VALUES (pg_catalog.cspark_slice_bounds(7,1,0)),(pg_catalog.cspark_slice_bounds(8,-1,0)) LIMIT 1',[['7']]),
                    ('VALUES (pg_catalog.cspark_slice_bounds(7,-1,-1)) LIMIT 0',[]),
                ]:
                    rows,errors,_,_=client.query(sql);assert not errors and rows==expected,(sql,rows,errors,expected);results.append({'sql':sql,'rows':rows})
                sql='SELECT v FROM (VALUES (pg_catalog.cspark_slice_bounds(7,1,0)),(pg_catalog.cspark_slice_bounds(8,-1,0))) t(v) ORDER BY v LIMIT 1'
                rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='XX000' and 'LIMIT must not be negative' in errors[0]['M'],(sql,rows,errors);results.append({'sql':sql,'error':errors[0]['C']})
                sql='VALUES (pg_catalog.cspark_slice_bounds(7,1,0))'
                wire=query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0]
                assert 'CSPARK_LOCAL_PLAN 67' in wire and '__cspark_slice_bounds' in wire,wire
                (root/'slice-guard.bound').write_text(wire)
                query('CREATE ROLE cspark_reader; SET ROLE cspark_reader; PREPARE reader_guard(integer,bigint,bigint) AS VALUES (pg_catalog.cspark_slice_bounds($1,$2,$3))')
                rows,errors,_,_=client.query('EXECUTE reader_guard(7,1,0)');assert not errors and rows==[['7']],(rows,errors)
                query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.cspark_slice_bounds(anyelement,bigint,bigint) FROM PUBLIC; SET ROLE cspark_reader')
                rows,errors,_,_=client.query('EXECUTE reader_guard(7,1,0)');assert errors and errors[0]['C']=='42501',(rows,errors);results.append({'cached_revoke':'42501'})
                query('RESET ROLE')
                (root/'slice-guard-acceptance.json').write_text(json.dumps({'checks':results},indent=2)+'\n')
                print('PASS PG slice guard '+str(len(results))+' cache, error and demand checks',flush=True);return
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
                        if name=='prefix':(root/('parameter-prefix-'+mode+'.bound')).write_text(query('SELECT pg_catalog.cspark_compile('+literal(body.replace('$1','2').replace('$2','0'))+')')[0][0])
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
                    query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id,amount) ON business.items TO cspark_reader; SET ROLE cspark_reader; SET plan_cache_mode=force_generic_plan')
                    query('PREPARE reader_slice(bigint,bigint) AS '+body);check('EXECUTE reader_slice(1,0)')
                    query('RESET ROLE; REVOKE SELECT(amount) ON business.items FROM cspark_reader; SET ROLE cspark_reader')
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
                query('CREATE ROLE cspark_slice_reader; GRANT USAGE ON SCHEMA business TO cspark_slice_reader; GRANT SELECT(id,amount) ON business.items TO cspark_slice_reader')
                query('CREATE FUNCTION business.slice_key(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS '+literal('SELECT $1')+'; REVOKE EXECUTE ON FUNCTION business.slice_key(integer) FROM PUBLIC; SET ROLE cspark_slice_reader')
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
            if args.case=='aggregate-quantified':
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
            if args.case=='nested-cardinality':
                for sql in [
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id AND b.id<3) FROM business.items a ORDER BY a.id',
                    'SELECT a.id,(SELECT (SELECT (SELECT d.amount FROM business.items d WHERE d.id=c.id) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 3',
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1',
                    'SELECT a.id,CASE WHEN a.id<2 THEN CAST(NULL AS NUMERIC) ELSE (SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) END FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.k,(SELECT (SELECT c.v FROM (VALUES (1,CAST(NULL AS INTEGER)),(2,7)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2)) b(k) WHERE b.k=a.k) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k',
                    'SELECT a.k,(SELECT (SELECT c.v FROM (VALUES (1,7),(2,NULL::integer)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2),(3)) b(k) WHERE b.k=a.k ORDER BY 1) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k',
                ]:check(sql)
                for depth in [2,4,6,8]:
                    value=f'n{depth}.v'
                    for level in range(depth,0,-1):
                        source='(VALUES (1,7),(2,NULL::integer))' if level==depth else '(VALUES (1,7),(2,NULL::integer),(3,9))'
                        value=f'(SELECT {value} FROM {source} n{level}(k,v) WHERE n{level}.k=n{level-1}.k)'
                    sql=f'SELECT n0.k,{value} FROM (VALUES (1),(2),(3)) n0(k) ORDER BY n0.k'
                    check(sql)
                    wire=query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0]
                    assert 'CSPARK_LOCAL_PLAN 68' in wire and '__cspark_deferred_error' in wire,wire
                    (root/f'nested-error-depth-{depth}.bound').write_text(wire)
                    if depth==6:
                        duplicate=value.replace('(VALUES (1,7),(2,NULL::integer))','(VALUES (1,7),(1,8),(2,NULL::integer))')
                        check(f'SELECT n0.k,{duplicate} FROM (VALUES (1),(2),(3)) n0(k) WHERE n0.k>1 ORDER BY n0.k')
                        check(f'SELECT n0.k,CASE WHEN n0.k=1 THEN 7 ELSE {duplicate} END FROM (VALUES (1),(2),(3)) n0(k) ORDER BY n0.k')
                failures=[]
                for sql in [
                    'SELECT a.k,(SELECT (SELECT c.v FROM (VALUES (1,7),(1,8),(2,NULL::integer)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2),(3)) b(k) WHERE b.k=a.k ORDER BY 1) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k',
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2',
                    'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id LIMIT 2',
                ]:
                    rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
                    assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'] and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
                    failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
                sql='SELECT a.id,(SELECT pg_catalog.cspark_scalar_value(b.id,CAST(-1 AS BIGINT)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1'
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
                (root/'nested-cardinality-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'unproven_private_guard_gate':sql},indent=2)+'\n')
                print('PASS nested scalar cardinality '+str(len(evidence))+' PG results and '+str(len(failures))+' errors',flush=True);return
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
                (root/'grouping-series.bound').write_text(query('SELECT pg_catalog.cspark_compile('+literal(grouping_series_sql[0])+')')[0][0])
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
                    if 'ORDER BY a.id LIMIT 1' in sql:(root/'sorted-scalar-demand.bound').write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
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
                query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(id) ON business.items TO cspark_reader; SET ROLE cspark_reader')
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
                def prepared(name,types,body,cases):
                    statement='PREPARE '+name+'('+types+') AS '+body
                    query(statement);oracle(statement.replace('business.items','items').replace('business.date_values','date_values'))
                    for arguments,state in cases:
                        sql='EXECUTE '+name+'('+arguments+')'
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
                prepared('ntile_canonical_frame','bigint,bigint',body,[('1,1',None),('NULL,1',None),('-1,1',None),('1,0',None)])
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
                    check('EXECUTE calendar_expression(INTERVAL '+literal(value)+','+str(factor)+')')
                    query('DEALLOCATE calendar_expression');oracle('DEALLOCATE calendar_expression')
                for suffix in ('',' WHERE id<0',' LIMIT 0'):
                    body='SELECT COUNT(*) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items'+suffix
                    statement='PREPARE calendar_demand(interval,double precision) AS '+body
                    query(statement);oracle(statement.replace('business.items','items'))
                    sql="EXECUTE calendar_demand(INTERVAL '1 day',0)"
                    error_evidence.append(native_baseline(sql))
                    query('DEALLOCATE calendar_demand');oracle('DEALLOCATE calendar_demand')
                # Completed portals release their jobs. Hold one real bound
                # portal after its first row while inspecting durable fragments.
                query('BEGIN READ ONLY');statement=b'calendar_wire';portal=b'calendar_live'
                body=b'SELECT COUNT(*) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.date_values'
                client.socket.sendall(packet(b'P',statement+b'\0'+body+b'\0'+struct.pack('!HII',2,1186,701)))
                parameters=[b'1 month',b'12'];bind=portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,2)
                for value in parameters:bind+=struct.pack('!I',len(value))+value
                bind+=struct.pack('!H',0)
                client.socket.sendall(packet(b'B',bind)+packet(b'E',portal+b'\0'+struct.pack('!I',1))+packet(b'S'))
                rows,errors,_,_=client.read_until(b'Z');assert len(rows)==1 and not errors,(rows,errors)
                saved=[]
                for path in (root/'master').rglob('execution.plan'):
                    if 'native_fragment' in path.read_text() or 'CSPARK_NATIVE_QUERY' in path.read_text():
                        target=root/('calendar-runtime-'+str(len(saved))+'.execution.plan');target.write_bytes(path.read_bytes());saved.append(target)
                assert saved,'runtime fragments lost native calendar execution'
                query('ROLLBACK')
                (root/'calendar-expression-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'generic_plan':True,'saved_native_execution_plans':list(map(str,saved)),'scope':'Worker initialization; basic interval arithmetic and LIMIT0; no execution or complete combinations'},indent=2)+'\n')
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
                error_evidence.append(native_baseline(sql))
            for expression in ['CASE WHEN id<0 THEN SUM(MOD(id,0)) OVER w ELSE 0 END','CASE WHEN active IS NULL THEN COUNT(MOD(id,0)) OVER w ELSE 0 END']:
                sql='SELECT id,'+expression+' FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) ORDER BY id'
                error_evidence.append(native_baseline(sql))
            for suffix in ['LIMIT 1','LIMIT 1 OFFSET 1','ORDER BY id LIMIT 2','ORDER BY id LIMIT 0']:
                check('SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items '+suffix)
            check('SELECT id,v FROM (SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) x WHERE id=0 LIMIT 1')
            check('SELECT id,SUM(MOD(100,id-2)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items LIMIT 1')
            pending=[]
            for sql in [
                'SELECT id,v FROM (SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) x WHERE id=0 LIMIT 1',
                'SELECT id,SUM(MOD(100,id-2)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items LIMIT 1',
            ]:
                check(sql)
            query('PREPARE aggregate_argument_parameter(integer) AS SELECT id,SUM(MOD(id,$1-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id')
            oracle('PREPARE aggregate_argument_parameter(integer) AS SELECT id,SUM(MOD(id,$1-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM items ORDER BY id')
            check('EXECUTE aggregate_argument_parameter(22)');check('EXECUTE aggregate_argument_parameter(NULL)');query('DEALLOCATE aggregate_argument_parameter')
            shared_sql='WITH x AS MATERIALIZED (SELECT id,SUM(MOD(id,id)) FILTER(WHERE id>0) OVER w v,COUNT(*) FILTER(WHERE active) OVER w n,REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id<0) OVER w r FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)) SELECT a.id,a.v,b.v,a.n,b.n,a.r,b.r FROM x a JOIN x b ON a.id=b.id ORDER BY a.id'
            check(shared_sql)
            replay_sql=shared_sql.replace('MOD(id,id)','MOD(id,CASE WHEN id=0 THEN 1 ELSE id END)').replace('MOD(id,0)','MOD(id,1)')
            expected=check(replay_sql);shared=query('SELECT pg_catalog.cspark_compile('+literal(replay_sql)+')')[0][0]
            shared_bound=root/'shared-aggregate-demand.bound';shared_bound.write_text(shared);assert shared.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(shared)[2].startswith('CSPARK_NATIVE_COMPOSITION ')
            run([install/'bin/pg_ctl','-D',oracle_data,'-m','fast','-w','stop']);oracle_process.wait(timeout=15)
            run([install/'bin/pg_ctl','-D',frontend/'data','-m','fast','-w','stop']);started=False
            expected=[tuple(None if v is None else int(v) for v in row) for row in expected]
            (root/'aggregate-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'window_filter_queries':filter_queries,'window_filter_errors':filter_errors,'constant_union_1001_rows_checked':True,'pending':pending,'native_query_saved':True,'workers':[worker_endpoint,peer_endpoint]},indent=2)+'\n')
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
            saved=query('SELECT pg_catalog.cspark_compile('+literal(mixed)+')')[0][0];assert saved.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(saved)[2].startswith('CSPARK_NATIVE_COMPOSITION '),saved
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
            lazy_saved=query('SELECT pg_catalog.cspark_compile('+literal(lazy_sql)+')')[0][0];assert lazy_saved.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(lazy_saved)[2].startswith('CSPARK_NATIVE_COMPOSITION '),lazy_saved
            (root/'lazy-frame-values.bound').write_text(lazy_saved)
            saved=query('SELECT pg_catalog.cspark_compile('+literal(requests[2])+')')[0][0];assert saved.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(saved)[2].startswith('CSPARK_NATIVE_COMPOSITION '),saved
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
            for offset in ['NULL','-1']:
                evidence.append(native_baseline('EXECUTE group_offset('+offset+')',reference='SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN CAST('+offset+' AS BIGINT) PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM read_parquet('+literal(typed)+') ORDER BY id'))
            query('DEALLOCATE group_offset')
            for condition in ['false','id=0']:
                request='SELECT id,SUM(amount) OVER(ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM business.items WHERE '+condition+' ORDER BY id'
                wanted=db.execute(request.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                assert [[int(row[0]),None if row[1] is None else Decimal(row[1])] for row in query(request)]==[list(row) for row in wanted];evidence.append(request)
            saved=query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0];assert saved.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(saved)[2].startswith('CSPARK_NATIVE_COMPOSITION '),saved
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
                saved=query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0]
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
            saved=query('SELECT pg_catalog.cspark_compile('+literal(mixed)+')')[0][0]
            assert saved.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(saved)[2].startswith('CSPARK_NATIVE_COMPOSITION '),saved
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
            def lag_check(sql,oracle=None):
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
                assert [normalize(row) for row in rows]==[normalize(row) for row in wanted],(sql,rows,wanted)
                evidence.append({'sql':sql,'fields':fields,'rows':len(rows)})
                return rows,fields
            types=[('items','id','id','-1'),('items','amount','id','-9'),('items','label','id',"'missing'"),
                   ('items','active','id','false'),('items','day','id',"DATE '2000-01-01'"),
                   ('money','price','id','CAST(-9 AS NUMERIC(18,2))'),('money','wide','id','CAST(0 AS NUMERIC(38,0))'),
                   ('small_numbers','value','id','CAST(0 AS SMALLINT)'),('real_numbers','value','id','CAST(0 AS REAL)'),
                   ('floating','value','value NULLS FIRST','CAST(0 AS DOUBLE PRECISION)')]
            for table,value,order,fallback in types:
                for name in ('LAG','LEAD'):
                    for args in [value,value+',0',value+',2,'+fallback]:
                        lag_check('SELECT '+value+' AS v,'+name+'('+args+') OVER(ORDER BY '+order+') AS shifted FROM business.'+table+' ORDER BY '+order)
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
                          'SELECT LAG(id) OVER(ORDER BY id '+frame.replace('NULL PRECEDING','NULL::BIGINT PRECEDING')+') AS lag FROM business.items')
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
            evidence.append(native_oracle('EXECUTE lag_narrow_frame(2147483648)',reference='SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST(2147483648 AS INTEGER) PRECEDING AND CURRENT ROW) AS lag FROM read_parquet('+literal(typed)+')',error=('XX000','out of range')))
            lag_check('EXECUTE lag_narrow_frame(1)','SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST(1 AS INTEGER) PRECEDING AND CURRENT ROW) AS lag FROM business.items')
            query('DEALLOCATE lag_narrow_frame')
            for i,request in enumerate([
                'SELECT LAG(id) OVER(ORDER BY id) AS previous FROM business.items',
                'SELECT LEAD(label,1,\'missing\') OVER(ORDER BY id) AS following FROM business.items',
                'SELECT LAG(price) OVER(ORDER BY id) AS previous FROM business.money',
            ]):
                _,fields=lag_check(request);statement=('lag_schema'+str(i)).encode();portal=('lag_portal'+str(i)).encode()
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader; SET ROLE cspark_reader')
            query('PREPARE lag_acl AS SELECT LAG(id) OVER(ORDER BY id) FROM business.items')
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.lag(anyelement) FROM PUBLIC; SET ROLE cspark_reader')
            failed('EXECUTE lag_acl','42501');query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC; DEALLOCATE lag_acl; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
            bound=query('SELECT pg_catalog.cspark_compile('+literal(peer_sql)+')')[0][0];(root/'lag-lead.bound').write_text(bound)
            assert bound.startswith('CSPARK_NATIVE_QUERY ') and shlex.split(bound)[2].startswith('CSPARK_NATIVE_COMPOSITION '),bound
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(k,r) ON business.using_right TO cspark_reader; SET ROLE cspark_reader')
            distinct_check('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC')
            failed('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,tag','42501')
            query('PREPARE distinct_acl AS SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC')
            query('RESET ROLE; REVOKE SELECT(r) ON business.using_right FROM cspark_reader; SET ROLE cspark_reader')
            failed('EXECUTE distinct_acl','42501')
            query('DEALLOCATE distinct_acl; RESET ROLE; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
            for index in [0,2,13,15]:
                (root/('distinct-on-'+str(index)+'.bound')).write_text(query('SELECT pg_catalog.cspark_compile('+literal(queries[index])+')')[0][0])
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
            rank_frame_error=native_baseline('SELECT RANK() OVER(ORDER BY id ROWS BETWEEN (1/0) PRECEDING AND CURRENT ROW) FROM business.items')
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT(k) ON business.using_left,business.using_right TO cspark_reader')
            query('SET ROLE cspark_reader')
            check_using('SELECT k FROM business.using_left a FULL JOIN business.using_right b USING(k)')
            failed('SELECT k,l FROM business.using_left a FULL JOIN business.using_right b USING(k)','42501')
            query('PREPARE using_acl AS SELECT k FROM business.using_left a NATURAL JOIN (SELECT k FROM business.using_right) b')
            query('RESET ROLE; REVOKE SELECT(k) ON business.using_right FROM cspark_reader; SET ROLE cspark_reader')
            failed('EXECUTE using_acl','42501')
            query('DEALLOCATE using_acl; RESET ROLE; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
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
                saved=root/('shuffle-'+str(len(evidence))+'.bound');saved.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                command=['--native-query',saved,'--partitions','3']
                for table,path in mapping.items():command.extend(['--table',table+'='+str(path)])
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            checks=[('lower(text)','LOWER(label)'),('abs(integer)','ABS(id)'),('sum(integer)','SUM(id)'),('avg(integer)','AVG(id)'),
                    ('bool_and(boolean)','BOOL_AND(active)'),('var_pop(integer)','VAR_POP(id)'),('count()','COUNT(*)'),
                    ('row_number()','ROW_NUMBER() OVER(ORDER BY id)'),('int4pl(integer,integer)','id+1'),('int4div(integer,integer)','id/2'),
                    ('int4eq(integer,integer)','id IN (1,2)'),('int8(integer)','CAST(id AS BIGINT)'),('textlike(text,text)',"label LIKE '你%'"),
                    ('extract(text,date)','EXTRACT(year FROM day)')]
            evidence=[]
            for index,(signature,expression) in enumerate(checks):
                sql='SELECT '+expression+' AS v FROM business.items';name='acl_'+str(index)
                query('SET ROLE cspark_reader');baseline=query(sql);query('PREPARE '+name+' AS '+sql)
                assert Counter(map(tuple,query('EXECUTE '+name)))==Counter(map(tuple,baseline));query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+signature+' FROM PUBLIC');query('SET ROLE cspark_reader')
                observed=[]
                for request in (sql,'EXECUTE '+name):
                    rows,errors,_,_=client.query(request);observed.append({'cached':request.startswith('EXECUTE'),'rows':len(rows),'state':errors[0]['C'] if errors else None})
                    if args.case=='builtin-permissions':assert not rows and errors and errors[0]['C']=='42501',(signature,request,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+signature+' TO PUBLIC');query('SET ROLE cspark_reader')
                assert Counter(map(tuple,query('EXECUTE '+name)))==Counter(map(tuple,baseline));query('DEALLOCATE '+name);query('RESET ROLE')
                evidence.append({'function':signature,'denied':observed,'restored':True})
            proxy_checks=[]
            if args.case=='builtin-permissions':
                for index,(signature,expression) in enumerate([
                    ('float8div(double precision,double precision)','id/2'),('float8(numeric)','AVG(id)'),
                    ('int4(numeric)','EXTRACT(year FROM day)'),('count()','AVG(id)')]):
                    sql='SELECT v FROM (SELECT '+expression+' AS v FROM business.items) nested';name='proxy_'+str(index)
                    query('SET ROLE cspark_reader');baseline=query(sql);query('PREPARE '+name+' AS '+sql);query('RESET ROLE')
                    query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+signature+' FROM PUBLIC');query('SET ROLE cspark_reader')
                    assert Counter(map(tuple,query(sql)))==Counter(map(tuple,baseline))
                    assert Counter(map(tuple,query('EXECUTE '+name)))==Counter(map(tuple,baseline))
                    explicit=['CAST(id AS DOUBLE PRECISION)/2.0','CAST(AVG(id) AS DOUBLE PRECISION)','CAST(EXTRACT(year FROM day) AS INTEGER)','COUNT(*)'][index]
                    rows,errors,_,_=client.query('SELECT '+explicit+' AS v FROM business.items')
                    assert not rows and errors and errors[0]['C']=='42501',(signature,explicit,rows,errors)
                    query('RESET ROLE')
                    query('GRANT EXECUTE ON FUNCTION pg_catalog.'+signature+' TO PUBLIC');query('SET ROLE cspark_reader');query('DEALLOCATE '+name);query('RESET ROLE')
                    proxy_checks.append({'implementation_only_function':signature,'nested_query':sql,'allowed':True})
                nested=["SELECT v FROM (SELECT LOWER(label) AS v FROM business.items) s",
                        "WITH s AS (SELECT LOWER(label) AS v FROM business.items) SELECT v FROM s",
                        "SELECT (SELECT LOWER(b.label) FROM business.items b WHERE b.id=1) AS v FROM business.items a WHERE a.id=1"]
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.lower(text) FROM PUBLIC');query('SET ROLE cspark_reader')
                for sql in nested:
                    rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.lower(text) TO PUBLIC')
                query('SET ROLE cspark_reader')
                query('BEGIN READ ONLY; DECLARE acl_cursor NO SCROLL CURSOR FOR SELECT id/2 AS v FROM business.items ORDER BY id')
                assert query('FETCH FORWARD 2 FROM acl_cursor')==[['0'],['0.5']]
                query('CLOSE acl_cursor; COMMIT');query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.lower(text) FROM PUBLIC');query('SET ROLE cspark_reader')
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
            predicates=[('LOWER(a.s)=LOWER(b.s)',True),('LOWER(a.s) IS NOT DISTINCT FROM LOWER(b.s)',True),('LEFT(a.s,1)=LEFT(b.s,1) AND a.id>b.id',True),('COALESCE(a.active,FALSE)=COALESCE(b.active,FALSE)',True),('CAST(a.id AS BIGINT)=CAST(b.id AS BIGINT)',True),('CAST(a.id AS BIGINT) IS NOT DISTINCT FROM CAST(b.id AS BIGINT)',True),('CAST(a.id AS SMALLINT)=CAST(b.id AS SMALLINT)',True),('CAST(a.id AS SMALLINT) IS NOT DISTINCT FROM CAST(b.id AS SMALLINT)',False),('LOWER(a.s)=LOWER(b.s) OR a.id=b.id',False)]
            evidence=[]
            for predicate,hashable in predicates:
                sql='SELECT a.id AS a,b.id AS b FROM '+source+' a JOIN '+source+' b ON '+predicate+' WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id'
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[str(v) for v in row] for row in db.execute(oracle).fetchall()];actual=query(sql)
                assert actual==expected,(sql,actual,expected)
                bound=root/('computed-'+str(len(evidence))+'.bound');bound.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                for strategy in ['auto','broadcast-right'] if hashable else ['auto']:
                    described=explain_native(['--native-query',bound,'--table','items='+str(typed),'--partitions','3','--join-strategy',strategy])
                    exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                    hashes=sum(row[row.index('kind')+1]=='0' for row in exchanges);broadcasts=sum(row[row.index('kind')+1]=='1' for row in exchanges)
                    assert hashes==(2 if hashable and strategy=='auto' else 0) and broadcasts==(0 if hashable and strategy=='auto' else 1),(predicate,strategy,described)
                    path=root/('computed-physical-'+str(len(evidence))+'.txt');path.write_text(described)
                    evidence.append({'sql':sql,'strategy':strategy,'hashable':hashable,'hash_exchanges':hashes,'broadcast_exchanges':broadcasts,'plan':str(path)})
            sql="SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON LOWER(a.label)=LOWER(b.label) AND MOD(1,a.id-a.id)=0"
            rows,errors,_,_=client.query(sql);assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            (root/'computed-join-acceptance.json').write_text(json.dumps({'checks':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'fallible_predicate_error_checked':True},ensure_ascii=False,indent=2)+'\n')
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
                "SELECT id,CONCAT_WS('|',LPAD(label,4,''),NULLIF(label,'你好'),RPAD(label,4,'x')) AS v FROM business.items ORDER BY id",
            ]
            for sql in concat_queries:
                oracle=sql.replace('CONCAT_WS(label)',"CONCAT_WS(label,NULL::VARCHAR)").replace("CONCAT_WS('|')","CONCAT_WS('|',NULL::VARCHAR)").replace("LPAD(label,4,'')","LEFT(label,4)").replace('business.items',"read_parquet("+literal(typed)+")")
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
                rows,errors,_,_=client.query('SELECT CONCAT_WS('+separator+",label,SUBSTRING(label,1,-1)) AS v FROM business.items LIMIT 1")
                assert not rows and errors and 'negative substring' in errors[0]['M'],(separator,rows,errors)
            failed("SELECT CONCAT_WS('|',id) FROM business.items",'0A000')
            failed("SELECT CONCAT_WS('|',VARIADIC ARRAY[label,'x']) FROM business.items",'0A000')
            assert query("SELECT pg_catalog.concat_ws('|') AS empty,pg_catalog.concat_ws(NULL::TEXT) AS missing")==[['',None]]
            assert json.loads((frontend/'frontend.json').read_text())['builtin_compatibility_revision']==1
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query("PREPARE concatws_acl AS SELECT CONCAT_WS('|',label,'x') FROM business.items WHERE id=1");query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.concat_ws(text,"any") FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ["SELECT CONCAT_WS('|',label,'x') FROM business.items",'EXECUTE concatws_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.concat_ws(text,"any") TO PUBLIC');query('SET ROLE cspark_reader')
            assert query('EXECUTE concatws_acl')==[['你好|x']];query('DEALLOCATE concatws_acl');query('RESET ROLE')
            query('SET ROLE cspark_reader');query('PREPARE separator_acl AS SELECT CONCAT_WS(label) FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.concat_ws(text) FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ['SELECT CONCAT_WS(label) FROM business.items','EXECUTE separator_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            assert query("SELECT CONCAT_WS('|',label,'x') FROM business.items WHERE id=1")==[['你好|x']]
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.concat_ws(text) TO PUBLIC');query('SET ROLE cspark_reader')
            assert query('EXECUTE separator_acl')==[['']];query('DEALLOCATE separator_acl');query('RESET ROLE')
            (root/'concat-ws-acceptance.json').write_text(json.dumps({'queries':concat_queries,'describe_oids':types,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'null_separator_error_checked':True,'function_acl_checked':True,'separator_only_overload_acl_checked':True,'builtin_compatibility_revision':1,'arrays_and_numeric_rejected':True},ensure_ascii=False,indent=2)+'\n')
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
                assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
                rows,errors,_,_=client.query('SELECT '+name+'(wide,fraction) FROM business.money LIMIT 1')
                assert not rows and errors and 'range' in errors[0]['M'].lower(),(rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query('PREPARE extrema_acl AS SELECT GREATEST(id,2) FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.int4gt(integer,integer) FROM PUBLIC');query('SET ROLE cspark_reader')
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
            for sql in ['SELECT NULLIF(CASE WHEN id>=0 THEN NULL::INTEGER ELSE id END,mod(1,id-id)) AS v FROM business.items LIMIT 1','SELECT NULLIF(mod(1,id-id),id) AS v FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and 'division by zero' in errors[0]['M'],(sql,rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query('PREPARE nullif_acl AS SELECT NULLIF(id,2) FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ['SELECT NULLIF(id,2) FROM business.items','EXECUTE nullif_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) TO PUBLIC');query('SET ROLE cspark_reader')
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
            for args_sql,message in [("2147483647,'你好'",'repeat result too large'),("2147483648,'x'",'out of range')]:
                rows,errors,_,_=client.query('EXECUTE repeat_argument('+args_sql+')');assert not rows and errors and message in errors[0]['M'],(rows,errors)
            query('DEALLOCATE repeat_argument')
            rows,errors,_,_=client.query('SELECT REPEAT(label,mod(1,id-id)) FROM business.items')
            assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            rows,errors,desc,_=client.query('SELECT REPEAT(label,2) AS r FROM business.items LIMIT 1');assert not errors and desc,(errors,desc)
            offset=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,offset+6)[0]==25
            for sql in ["SELECT REPEAT(label,1.5) FROM business.items","SELECT REPEAT(id,2) FROM business.items","SELECT REPEAT(label) FROM business.items"]:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query('PREPARE repeat_acl AS SELECT REPEAT(label,2) FROM business.items WHERE id=1');baseline=query('EXECUTE repeat_acl');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.repeat(text,integer) FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ['SELECT REPEAT(label,2) FROM business.items','EXECUTE repeat_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.repeat(text,integer) TO PUBLIC');query('SET ROLE cspark_reader')
            assert query('EXECUTE repeat_acl')==baseline;query('DEALLOCATE repeat_acl');query('RESET ROLE')
            (root/'text-repeat-acceptance.json').write_text(json.dumps({'queries':repeat_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'describe_oid':25,'oversize_rejected':True,'error_zero_delivery':True,'function_acl_checked':True},ensure_ascii=False,indent=2)+'\n')
            print('PASS repeat Unicode/NULL/negative counts, combinations, parameters and function ACL',flush=True)
            return
        if args.case=='text-padding':
            for name in ['lpad','rpad']:
                db.execute("CREATE MACRO cspark_"+name+"(s,n,p) AS CASE WHEN s IS NULL OR n IS NULL OR p IS NULL THEN NULL WHEN p='' THEN left(s,greatest(n,0)) ELSE "+name+"(s,n,p) END")
            source="(SELECT id,CASE id WHEN 1 THEN ' Aaé你好 ' WHEN 2 THEN ' x ' WHEN 3 THEN '' WHEN 4 THEN '😀é' ELSE label END AS s FROM business.items) t"
            padding_queries=[
                "SELECT id,LPAD(s,8,'é😀') AS l,RPAD(s,8,'é😀') AS r,LPAD(s,1,'x') AS t,RPAD(s,0,'x') AS z FROM "+source+" ORDER BY id",
                "SELECT id,LPAD(s,8,'') AS l,RPAD(s,1,'') AS r,LPAD(s,-2,'') AS n,RPAD(s,-2,'x') AS p,LPAD(s,8) AS d FROM "+source+" ORDER BY id",
                "SELECT id,LPAD(s,-2147483648,'x') AS n,RPAD(s,2147483647,'') AS huge,LPAD(s,NULL,'x') AS nl,RPAD(s,-1,NULL) AS np FROM "+source+" ORDER BY id",
                "SELECT LPAD(label,4,'x') AS k,COUNT(*),COUNT(DISTINCT RPAD(label,3,'')) AS d FROM business.items GROUP BY LPAD(label,4,'x') ORDER BY k NULLS FIRST",
                "SELECT RPAD(label,4,'é') AS k,COUNT(*),GROUPING(RPAD(label,4,'é')) AS g FROM business.items GROUP BY ROLLUP(RPAD(label,4,'é')) ORDER BY g,k NULLS FIRST",
                "SELECT DISTINCT LPAD(label,6,'x') AS v FROM business.items ORDER BY v NULLS FIRST LIMIT 4",
                "SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON LPAD(a.label,4,'x')=RPAD(b.label,4,'x') WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id",
                "SELECT id,COUNT(LPAD(label,4,'x')) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items ORDER BY id",
                "SELECT id FROM business.items ORDER BY LPAD(label,6,'x') NULLS FIRST,id DESC LIMIT 8 OFFSET 2",
            ]
            for sql in padding_queries:
                oracle=sql.replace('LPAD(s,8)',"LPAD(s,8,' ')").replace('LPAD(','cspark_lpad(').replace('RPAD(','cspark_rpad(').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            query('PREPARE padding_argument(integer,text) AS SELECT LPAD(label,$1,$2) AS l,RPAD(label,$1,$2) AS r FROM business.items WHERE id=1')
            for args_sql,expected in [("5,'éx'",[['éxé你好','你好éxé']]),("-2,'x'",[['','']]),("5,''",[['你好','你好']]),("NULL,'x'",[[None,None]]),("-1,NULL",[[None,None]])]:
                assert query('EXECUTE padding_argument('+args_sql+')')==expected,(args_sql,expected)
            rows,errors,_,_=client.query("EXECUTE padding_argument(2147483648,'x')")
            assert not rows and errors and errors[0]['C']=='22003',(rows,errors);query('DEALLOCATE padding_argument')
            for name in ['LPAD','RPAD']:
                rows,errors,_,_=client.query('SELECT '+name+"(label,mod(1,id-id),'x') AS v FROM business.items")
                assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            rows,errors,desc,_=client.query("SELECT LPAD(label,4) AS l,RPAD(label,4,'x') AS r FROM business.items LIMIT 1")
            assert not errors and desc,(errors,desc);offset=2;types=[]
            for _ in range(struct.unpack_from('!H',desc)[0]):
                offset=desc.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',desc,offset+6)[0]);offset+=18
            assert types==[25,25],types
            for name in ['lpad','rpad']:
                rows,errors,_,_=client.query('SELECT '+name+"(label,268435455,'x') FROM business.items LIMIT 1")
                assert not rows and errors and 'padding length too large' in errors[0]['M'],(rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            for name in ['lpad','rpad']:
                for signature,sql in [('text,integer',name+'(label,4)'),('text,integer,text',name+"(label,4,'x')")]:
                    query('SET ROLE cspark_reader');query('PREPARE padding_acl AS SELECT '+sql+' FROM business.items WHERE id=1');baseline=query('EXECUTE padding_acl');query('RESET ROLE')
                    query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+name+'('+signature+') FROM PUBLIC');query('SET ROLE cspark_reader')
                    for denied in ['SELECT '+sql+' FROM business.items','EXECUTE padding_acl']:
                        rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
                    query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+name+'('+signature+') TO PUBLIC');query('SET ROLE cspark_reader')
                    assert query('EXECUTE padding_acl')==baseline;query('DEALLOCATE padding_acl');query('RESET ROLE')
            (root/'text-padding-acceptance.json').write_text(json.dumps({'queries':padding_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'parameters_checked':True,'describe_oids':types,'oversize_rejected':True,'error_zero_delivery':True,'four_function_acl_signatures_checked':True},ensure_ascii=False,indent=2)+'\n')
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
                assert errors and not rows and 'division by zero' in errors[0]['M'],(form,rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query('PREPARE truth_acl AS SELECT active IS TRUE AS t FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.booleq(boolean,boolean) FROM PUBLIC');query('SET ROLE cspark_reader')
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
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active IS DISTINCT FROM b.active WHERE a.id<4 AND b.id<4 ORDER BY a.id,b.id',
                'SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active IS NOT DISTINCT FROM b.active OR a.id=b.id WHERE a.id<4 AND b.id<4 ORDER BY a.id,b.id',
            ]
            typed_keys=[('items','id',typed),('items','label',typed),('small_numbers','value',small_file),('real_numbers','value',real_file),('floating','value',floating_file),('date_values','day',dates_file),('money','price',money),('money','fraction',money)]
            def typed_join(table,field):
                identity='value' if table=='floating' else 'id'
                return 'SELECT a.'+identity+' AS a,b.'+identity+' AS b FROM business.'+table+' a JOIN business.'+table+' b ON a.'+field+' IS NOT DISTINCT FROM b.'+field+' ORDER BY a.'+identity+' NULLS FIRST,b.'+identity+' NULLS FIRST'
            equality_queries.extend(typed_join(table,field) for table,field,_ in typed_keys)
            for sql in equality_queries:
                oracle=sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values').replace('business.small_numbers','small_numbers').replace('business.real_numbers','real_numbers').replace('business.floating','floating')
                expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(sql,actual,expected)
            physical_checks=[]
            for comparison in ['IS NOT DISTINCT FROM','IS DISTINCT FROM']:
                sql='SELECT a.id AS a,b.id AS b FROM business.items a JOIN business.items b ON a.active '+comparison+' b.active WHERE a.id<6 AND b.id<6 ORDER BY a.id,b.id'
                bound=root/('null-safe-'+str(len(physical_checks))+'.bound');bound.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                for strategy in ['auto','shuffle','broadcast-right'] if comparison=='IS NOT DISTINCT FROM' else ['auto']:
                    described=explain_native(['--native-query',bound,'--table','items='+str(typed),'--partitions','3','--join-strategy',strategy])
                    exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
                    hashes=sum(row[row.index('kind')+1]=='0' for row in exchanges);broadcasts=sum(row[row.index('kind')+1]=='1' for row in exchanges)
                    expected_hash=comparison=='IS NOT DISTINCT FROM' and strategy!='broadcast-right'
                    assert hashes==(2 if expected_hash else 0) and broadcasts==(0 if expected_hash else 1),(comparison,strategy,described)
                    path=root/('null-safe-physical-'+str(len(physical_checks))+'.txt');path.write_text(described)
                    physical_checks.append({'comparison':comparison,'strategy':strategy,'hash_exchanges':hashes,'broadcast_exchanges':broadcasts,'plan':str(path)})
            for table,field,file in typed_keys:
                sql=typed_join(table,field)
                bound=root/('null-safe-'+str(len(physical_checks))+'.bound');bound.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                described=explain_native(['--native-query',bound,'--table',table+'='+str(file),'--partitions','3','--join-strategy','auto'])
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
            for failure in ['id+2147483647','mod(1,id-id)']:
                rows,errors,_,_=client.query('SELECT id FROM business.items WHERE NULL::INTEGER IS DISTINCT FROM '+failure)
                assert errors and not rows,(failure,rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query('PREPARE distinct_acl AS SELECT id IS DISTINCT FROM 2 AS d FROM business.items WHERE id=1');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ['SELECT id IS DISTINCT FROM 2 FROM business.items','EXECUTE distinct_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.int4eq(integer,integer) TO PUBLIC');query('SET ROLE cspark_reader')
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
                actual=query("SELECT date_part('"+part+"',day) FROM business.date_values ORDER BY id")
                expected=[[None if row[0] is None else str(float(row[0]))] for row in db.execute("SELECT date_part('"+part+"',day) FROM date_values ORDER BY id").fetchall()]
                assert [[None if v is None else float(v) for v in row] for row in actual]==[[None if v is None else float(v) for v in row] for row in expected],(part,actual,expected)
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.date_values TO cspark_reader')
            query('SET ROLE cspark_reader')
            query('PREPARE date_acl AS SELECT EXTRACT(year FROM day) AS y FROM business.date_values WHERE id=4')
            query("PREPARE alias_acl AS SELECT date_part('year',day) FROM business.date_values WHERE id=4")
            assert query('EXECUTE date_acl')==[['2000']];query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.extract(text,date) FROM PUBLIC')
            query('SET ROLE cspark_reader')
            assert query('EXECUTE alias_acl')==[['2000']]
            for denied in ['SELECT EXTRACT(year FROM day) FROM business.date_values','EXECUTE date_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE')
            query('GRANT EXECUTE ON FUNCTION pg_catalog.extract(text,date) TO PUBLIC');query('SET ROLE cspark_reader')
            assert query('EXECUTE date_acl')==[['2000']];query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.date_part(text,date) FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ["SELECT date_part('year',day) FROM business.date_values",'EXECUTE alias_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            assert query('EXECUTE date_acl')==[['2000']];query('RESET ROLE')
            query('GRANT EXECUTE ON FUNCTION pg_catalog.date_part(text,date) TO PUBLIC');query('SET ROLE cspark_reader')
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
                path=root/('cte-inline-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0]);assert path.read_text().startswith('CSPARK_NATIVE_QUERY '),path
                explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3']);evidence.append({'sql':sql,'rows':len(rows),'saved_plan_explain':True})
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
            rows,errors,_,_=client.query('WITH s AS (SELECT id,MOD(1,id-id) AS bad FROM business.items) SELECT a.bad,b.bad FROM s a JOIN s b ON a.id=b.id');assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            sql='WITH s AS (SELECT id,ABS(amount) AS x FROM business.items) SELECT a.x,b.x FROM s a JOIN s b ON a.id=b.id ORDER BY a.id'
            query('SET ROLE cspark_reader');baseline=query(sql);query('PREPARE cte_inline_acl AS '+sql);query('RESET ROLE');query('REVOKE EXECUTE ON FUNCTION pg_catalog.abs(bigint) FROM PUBLIC');query('SET ROLE cspark_reader')
            for request in [sql,'EXECUTE cte_inline_acl']:
                rows,errors,_,_=client.query(request);assert not rows and errors and errors[0]['C']=='42501',(request,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.abs(bigint) TO PUBLIC');query('SET ROLE cspark_reader');assert query('EXECUTE cte_inline_acl')==baseline;query('DEALLOCATE cte_inline_acl');query('RESET ROLE')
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
                path=root/('regression-means-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3']);assert 'partial/merge' not in physical,(sql,physical)
                saved=root/('regression-means-'+str(len(evidence))+'.txt');saved.write_text(physical);evidence.append({'sql':sql,'rows':len(actual),'physical_plan':str(saved)})
            for function,field in [('REGR_AVGX','x'),('REGR_AVGY','y')]:
                observed=float(query('SELECT '+function+'(DISTINCT y,x) FROM '+source)[0][0]);expected=db.execute('SELECT AVG('+field+') FROM (SELECT DISTINCT y::DOUBLE y,x::DOUBLE x FROM '+source.replace('business.items',"read_parquet("+literal(typed)+")")+' WHERE x IS NOT NULL AND y IS NOT NULL) p').fetchone()[0]
                assert math.isclose(observed,expected,rel_tol=1e-12,abs_tol=1e-12),(observed,expected)
                assert query('SELECT '+function+'(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items')==[[None]]
                rows,errors,_,_=client.query('SELECT '+function+'(MOD(1,id-id),amount) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            assert query('SELECT REGR_AVGX(id,amount),REGR_AVGY(id,amount) FROM business.items WHERE false')==[[None,None]]
            query('PREPARE regression_means_argument(double precision) AS SELECT REGR_AVGX(id,$1),REGR_AVGY(id,$1) FROM business.items')
            assert query('EXECUTE regression_means_argument(NULL)')==[[None,None]];assert query('EXECUTE regression_means_argument(1)')[0][0]=='1';query('DEALLOCATE regression_means_argument')
            rows,errors,desc,_=client.query('SELECT REGR_AVGX(id,amount) AS m FROM business.items');assert not errors and desc;offset=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,offset+6)[0]==701
            for sql in ['SELECT REGR_AVGX(label,id) FROM business.items','SELECT REGR_AVGY(id) FROM business.items','SELECT REGR_AVGX(id,amount) FILTER(WHERE id<4) OVER() FROM business.items','SELECT REGR_AVGY(DISTINCT id,amount) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors,(sql,rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            for function in ['regr_avgx','regr_avgy']:
                query('SET ROLE cspark_reader');query('PREPARE regression_means_acl AS SELECT '+function+'(id,amount) FROM business.items');baseline=query('EXECUTE regression_means_acl');query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) FROM PUBLIC');query('SET ROLE cspark_reader')
                for denied in ['SELECT '+function+'(id,amount) FROM business.items','EXECUTE regression_means_acl']:
                    rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) TO PUBLIC');query('SET ROLE cspark_reader');assert query('EXECUTE regression_means_acl')==baseline;query('DEALLOCATE regression_means_acl');query('RESET ROLE')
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
                path=root/('regr-count-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3'])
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');query('PREPARE regr_count_acl AS SELECT REGR_COUNT(id,amount) FROM business.items');baseline=query('EXECUTE regr_count_acl');query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.regr_count(double precision,double precision) FROM PUBLIC');query('SET ROLE cspark_reader')
            for denied in ['SELECT REGR_COUNT(id,amount) FROM business.items','EXECUTE regr_count_acl']:
                rows,errors,_,_=client.query(denied);assert not rows and errors and errors[0]['C']=='42501',(denied,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.regr_count(double precision,double precision) TO PUBLIC');query('SET ROLE cspark_reader')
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
                        if reference is None or isinstance(reference,float) and math.isnan(reference):assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,float):assert value is not None and math.isclose(float(value),reference,rel_tol=1e-9,abs_tol=1e-12),(sql,value,reference)
                        else:assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                path=root/('correlation-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3']);assert 'partial/merge' not in physical,(sql,physical)
                output=root/('correlation-'+str(len(evidence))+'.txt');output.write_text(physical);evidence.append({'sql':sql,'rows':len(rows),'complete_input':True,'physical_plan':str(output)})
            # Independent positive/negative affine data and PG zero-variance contract.
            finite=query('SELECT CORR(id,2*id),CORR(id,-2*id) FROM business.items WHERE id BETWEEN 1 AND 3')
            assert len(finite)==1 and math.isclose(float(finite[0][0]),1) and math.isclose(float(finite[0][1]),-1),finite
            assert query('SELECT CORR(id,amount) FROM business.items WHERE id=1')==[[None]]
            assert query('SELECT CORR(id,1),CORR(1,id) FROM business.items')==[[None,None]]
            assert query('SELECT CORR(x,y) FROM (VALUES (1::DOUBLE PRECISION,1::DOUBLE PRECISION),(2,1)) t(x,y)')==[[None]]
            assert query('SELECT CORR(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items')==[[None]]
            rows,errors,_,_=client.query('SELECT CORR(MOD(1,id-id),amount) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            for token in ['NaN','Infinity','-Infinity']:
                rows,errors,_,_=client.query("SELECT CORR(id,CAST('"+token+"' AS DOUBLE PRECISION)) FROM business.items");assert not rows and errors and 'out of range' in errors[0]['M'],(token,rows,errors)
            query('PREPARE correlation_parameter(double precision) AS SELECT CORR(id,$1) FROM business.items')
            assert query('EXECUTE correlation_parameter(NULL)')==[[None]];assert query('EXECUTE correlation_parameter(1)')==[[None]];query('DEALLOCATE correlation_parameter')
            rows,errors,description,_=client.query('SELECT CORR(id,amount) FROM business.items');assert not errors;offset=description.index(b'\0',2)+1;oid=struct.unpack_from('!I',description,offset+6)[0];assert oid==701,oid
            for sql,state in [('SELECT CORR(id) FROM business.items','42883'),('SELECT CORR(id,amount,id) FROM business.items','42883'),('SELECT CORR(DISTINCT id,amount) OVER() FROM business.items','0A000'),('SELECT CORR(id,amount) FILTER(WHERE active) OVER() FROM business.items','0A000')]:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']==state,(sql,rows,errors)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            sql='SELECT CORR(id,amount) FROM business.items';query('SET ROLE cspark_reader');baseline=query(sql);query('PREPARE correlation_acl AS '+sql);query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.corr(double precision,double precision) FROM PUBLIC');query('SET ROLE cspark_reader')
            for request in [sql,'EXECUTE correlation_acl']:
                rows,errors,_,_=client.query(request);assert not rows and errors and errors[0]['C']=='42501',(request,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.corr(double precision,double precision) TO PUBLIC');query('SET ROLE cspark_reader')
            assert query('EXECUTE correlation_acl')==baseline;query('DEALLOCATE correlation_acl');query('RESET ROLE')
            (root/'correlation-acceptance.json').write_text(json.dumps({'queries':evidence,'independent_affine':True,'single_pair':None,'zero_variance':None,'prepared_null':True,'describe_oid':oid,'distinct_filter_error_guard':True,'error_zero_delivery':True,'function_acl_cached':True,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'floating_comparison':{'rel_tol':1e-9,'abs_tol':1e-12},'nonfinite_policy':'native error for nonfinite multirow state; Spark ANSI and legacy config not migrated'},indent=2)+'\n')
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
                path=root/('covariance-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3'])
                assert 'partial/merge' not in physical,(sql,physical)
                output=root/('covariance-'+str(len(evidence))+'.txt');output.write_text(physical)
                evidence.append({'sql':sql,'rows':len(rows),'complete_input':True,'physical_plan':str(output)})
            assert query('SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount) FROM business.items WHERE id=1')==[[None,'0']]
            for function in ['COVAR_SAMP','COVAR_POP']:
                sql='SELECT '+function+'(DISTINCT MOD(1,id-id),amount) FILTER(WHERE id<0) FROM business.items'
                assert query(sql)==[[None]]
                rows,errors,_,_=client.query('SELECT '+function+'(MOD(1,id-id),amount) FROM business.items');assert not rows and errors and 'division by zero' in errors[0]['M'],(rows,errors)
            query('PREPARE covariance_parameter(double precision) AS SELECT COVAR_SAMP(id,$1),COVAR_POP(id,$1) FROM business.items')
            assert query('EXECUTE covariance_parameter(NULL)')==[[None,None]];assert query('EXECUTE covariance_parameter(1)')==[['0','0']];query('DEALLOCATE covariance_parameter')
            rows,errors,description,_=client.query('SELECT COVAR_SAMP(id,amount),COVAR_POP(id,amount) FROM business.items');assert not errors;offset=2;oids=[]
            for _ in range(struct.unpack_from('!H',description)[0]):offset=description.index(b'\0',offset)+1;oids.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
            assert oids==[701,701],oids
            for sql in ['SELECT COVAR_SAMP(id) FROM business.items','SELECT COVAR_POP(id,amount,id) FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42883',(sql,rows,errors)
            for sql in ['SELECT COVAR_SAMP(DISTINCT id,amount) OVER() FROM business.items','SELECT COVAR_POP(id,amount) FILTER(WHERE active) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
            # Independent finite formula: x=1,2,3 and y=2*x gives sample=2, population=4/3.
            finite=query('SELECT COVAR_SAMP(id,2*id),COVAR_POP(id,2*id) FROM business.items WHERE id BETWEEN 1 AND 3')
            assert len(finite)==1 and math.isclose(float(finite[0][0]),2) and math.isclose(float(finite[0][1]),4/3),finite
            for token in ['NaN','Infinity','-Infinity']:
                nonfinite=query("SELECT COVAR_SAMP(id,CAST('"+token+"' AS DOUBLE PRECISION)),COVAR_POP(id,CAST('"+token+"' AS DOUBLE PRECISION)) FROM business.items")
                assert len(nonfinite)==1 and all(math.isnan(float(v)) for v in nonfinite[0]),(token,nonfinite)
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            for function in ['covar_samp','covar_pop']:
                sql='SELECT '+function+'(id,amount) FROM business.items'
                query('SET ROLE cspark_reader');baseline=query(sql);query('PREPARE covariance_acl AS '+sql);query('RESET ROLE')
                query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) FROM PUBLIC');query('SET ROLE cspark_reader')
                for request in [sql,'EXECUTE covariance_acl']:
                    rows,errors,_,_=client.query(request);assert not rows and errors and errors[0]['C']=='42501',(request,rows,errors)
                query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION pg_catalog.'+function+'(double precision,double precision) TO PUBLIC');query('SET ROLE cspark_reader')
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
                path=root/('local-distinct-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                physical=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3'])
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
                    path=root/('multi-group-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                    physical=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3']);assert ('partial/merge' in physical)==partial,(sql,partial,physical)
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
                path=root/('count-partial-'+str(len(evidence))+'.bound');path.write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
                described=explain_native(['--native-query',path,'--table','items='+str(typed),'--partitions','3'])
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');baseline=query('SELECT COUNT(id,label) OVER() FROM business.items')
            query('PREPARE window_count_acl AS SELECT COUNT(id,label) OVER() FROM business.items');query('RESET ROLE')
            signature='pg_catalog.count("any","any")';query('REVOKE EXECUTE ON FUNCTION '+signature+' FROM PUBLIC');query('SET ROLE cspark_reader')
            for sql in ['EXECUTE window_count_acl','SELECT COUNT(id,label) OVER() FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
            query('RESET ROLE');query('GRANT EXECUTE ON FUNCTION '+signature+' TO PUBLIC');query('SET ROLE cspark_reader');assert query('EXECUTE window_count_acl')==baseline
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
                if 'MOD(' in sql:(root/'multi-count-filter.bound').write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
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
            query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader')
            query('SET ROLE cspark_reader');baseline=query('SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM business.items')
            query('PREPARE count_acl AS SELECT COUNT(id,amount),COUNT(DISTINCT id,amount) FROM business.items');query('RESET ROLE')
            signature='pg_catalog.count("any","any")'
            query('REVOKE EXECUTE ON FUNCTION '+signature+' FROM PUBLIC');query('SET ROLE cspark_reader')
            for sql in ['EXECUTE count_acl','SELECT COUNT(id,amount) FROM business.items']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
            assert query('SELECT COUNT(id) FROM business.items');query('RESET ROLE')
            query('GRANT EXECUTE ON FUNCTION '+signature+' TO PUBLIC');query('SET ROLE cspark_reader');assert query('EXECUTE count_acl')==baseline
            query('RESET ROLE');query('DEALLOCATE count_acl')
            for sql in ['SELECT COUNT(oid,proname) FROM pg_catalog.pg_proc']:
                rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
            (root/'multi-count-acceptance.json').write_text(json.dumps({'queries':evidence,'prepared_null':True,'error_zero_delivery':True},indent=2)+'\n')
            print('PASS multi-argument COUNT ordinary/DISTINCT, typed NULL domains, FILTER and prepared parameters',flush=True)
            return
        if args.case=='duplicate-labels':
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
            if args.case=='native-sql-udf':query('SET cspark.native_planning=on')
            query('CREATE SEQUENCE public.udf_calls')
            definitions=[
                "CREATE FUNCTION public.udf_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+1'",
                "CREATE FUNCTION public.udf_null(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT COALESCE($1,7)'",
                "CREATE FUNCTION public.udf_volatile(bigint) RETURNS bigint LANGUAGE SQL VOLATILE AS $$SELECT nextval('public.udf_calls')+$1$$",
            ]
            for sql in definitions:query(sql)
            supported=[]
            for sql,expected in [
                ('SELECT public.udf_strict(id) FROM business.items ORDER BY id',[[str(row[0]+1)] for row in db.execute('SELECT id FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()]),
                ('SELECT public.udf_strict(NULL::INTEGER) FROM business.items',[[None]]*23),
                ('SELECT public.udf_null(id) FROM business.items ORDER BY id',[[str(row[0])] for row in db.execute('SELECT id FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()]),
                ('SELECT public.udf_null(NULL::INTEGER) FROM business.items',[['7']]*23),
                ('SELECT public.udf_strict(1)',[['2']]),
            ]:
                actual=query(sql);assert actual==expected,(sql,actual,expected);supported.append({'sql':sql,'rows':len(actual)})
            query("CREATE FUNCTION public.udf_args(a integer,b integer DEFAULT 2) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT a+b'")
            query("CREATE FUNCTION public.udf_default_call(a integer,b integer DEFAULT public.udf_strict(1)) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT a+b'")
            argument_results=[]
            for sql,wanted in [
                ('SELECT public.udf_args(id) FROM business.items WHERE id=0',[['2']]),
                ('SELECT public.udf_args(b=>5,a=>id) FROM business.items WHERE id=0',[['5']]),
                ('SELECT public.udf_args(id,b=>3) FROM business.items WHERE id=0',[['3']]),
                ('SELECT public.udf_default_call(id) FROM business.items WHERE id=0',[['2']]),
            ]:
                actual=query(sql);assert actual==wanted,(sql,actual,wanted);argument_results.append({'sql':sql,'rows':actual})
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

            query('CREATE ROLE cspark_reader; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.items TO cspark_reader; SET ROLE cspark_reader')
            query('PREPARE udf_acl AS SELECT public.udf_nested(id) FROM business.items WHERE id=0');assert query('EXECUTE udf_acl')==[['7']]
            query('RESET ROLE; REVOKE EXECUTE ON FUNCTION public.udf_strict(integer) FROM PUBLIC; SET ROLE cspark_reader')
            rows,errors,_,_=client.query('EXECUTE udf_acl');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION public.udf_strict(integer) TO PUBLIC; DEALLOCATE udf_acl; DROP OWNED BY cspark_reader; DROP ROLE cspark_reader')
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
                probes=[
                    ('recursive_union_all',"WITH RECURSIVE t(v) AS (SELECT id FROM business.items WHERE id=0 UNION ALL SELECT v+1 FROM t WHERE v<3) SELECT v FROM t"),
                    ('recursive_union_distinct',"WITH RECURSIVE t(v) AS (SELECT id FROM business.items WHERE id=0 UNION SELECT v FROM t) SELECT v FROM t"),
                    ('recursive_unused',"WITH RECURSIVE t(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM t WHERE v<3) SELECT id FROM business.items WHERE id=0"),
                    ('lateral_series',"SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v) WHERE a.id<4"),
                    ('rows_from_zip',"SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN ROWS FROM(generate_series(1,2),generate_series(1,3)) s(x,y) WHERE a.id=0"),
                    ('unnest',"SELECT a.id,u.v FROM business.items a CROSS JOIN unnest(ARRAY[1,NULL,2]) u(v) WHERE a.id=0"),
                ]
                supported=[]
                for sql,wanted in [
                    ("SELECT id,generate_series(1,3) FROM business.items WHERE id=0",[('0',str(i)) for i in range(1,4)]),
                    ("SELECT a.id,s.v FROM business.items a CROSS JOIN generate_series(1,3) s(v) WHERE a.id=0",[('0',str(i)) for i in range(1,4)]),
                    ("SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN generate_series(1,3) WITH ORDINALITY s(v,n) WHERE a.id=0",[('0',str(i),str(i)) for i in range(1,4)]),
                ]:
                    assert Counter(map(tuple,query(sql)))==Counter(wanted),sql;supported.append(sql)
                extension_evidence=[]
                for name,sql in probes:
                    rows,errors,_,_=client.query(sql)
                    assert not rows and errors and errors[0]['C']=='0A000',(name,sql,rows,errors)
                    extension_evidence.append({'case':name,'sql':sql,'sqlstate':errors[0]['C'],'reason':errors[0]['M'],'no_rows':True})
                assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='udf_calls'")==[[None]]
                native_probes=[]
                for sql,wanted in [
                    ("SELECT * FROM generate_series(3,1,-1)",[(3,),(2,),(1,)]),
                    ("SELECT generate_series(1,3,0)",[([],)]),
                    ("SELECT * FROM generate_series(NULL::BIGINT,3)",[]),
                    ("WITH RECURSIVE t(v) AS (VALUES (0) UNION SELECT v FROM t) SELECT * FROM t",[(0,)]),
                ]:
                    actual=db.execute(sql).fetchall();assert actual==wanted,(sql,actual,wanted)
                    native_probes.append({'sql':sql,'rows':actual,'scope':'native DuckDB oracle only; no cspark support claim'})
                try:db.execute('SELECT * FROM generate_series(1,3,0)').fetchall()
                except duckdb.Error as error:native_probes.append({'sql':'SELECT * FROM generate_series(1,3,0)','error':str(error).splitlines()[0]})
                else:raise AssertionError('native table generator accepted zero step')
                (root/'extension-assessment.json').write_text(json.dumps({'extension_rejections':extension_evidence,'integer_series_results':supported,'native_probes':native_probes,'udf_results':udf_supported,'udf_rejections':rejected,'volatile_sequence_untouched':True,'workers':[worker_endpoint,peer_endpoint],'status':'bounded integer FROM/ordinality execution verified; other admission gaps retained'},indent=2)+'\n')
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
            failed('SELECT BOOL_OR(active) FILTER(WHERE id>0) OVER() FROM business.items','0A000')
            # Existing FILTER lowering must suppress a fallible argument on
            # excluded rows and still report errors before any row delivery.
            assert query('SELECT BOOL_AND(CAST(id AS SMALLINT)>0) FILTER(WHERE id>0) FROM business.items')==[['t']]
            assert query('SELECT BOOL_OR(ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END)>0) FILTER(WHERE id<22) FROM business.items')==[['t']]
            rows,errors,_,_=client.query('SELECT BOOL_OR(ABS(CASE WHEN id=22 THEN (-2147483648)::INTEGER ELSE id END)>0) FROM business.items')
            assert errors and not rows,(rows,errors)
            (root/'boolean-aggregate-acceptance.json').write_text(json.dumps({'queries':boolean_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'describe_oids':types},indent=2)+'\n')
            print('PASS boolean Min/Max lowering, NULL/empty/DISTINCT/FILTER/ROLLUP/Join and mixed moving windows',flush=True)
            return
        if args.case in ('aggregate-distinct','aggregate-filter'):
            distinct_queries=[
                'SELECT SUM(DISTINCT LENGTH(label)) AS s,AVG(DISTINCT LENGTH(label)) AS a,MIN(DISTINCT label) AS lo,MAX(DISTINCT label) AS hi,COUNT(DISTINCT label) AS c,COUNT(*) AS n,SUM(LENGTH(label)) AS total FROM business.items',
                'SELECT active,SUM(DISTINCT id) AS s,AVG(DISTINCT id) AS a,COUNT(DISTINCT label) AS l,COUNT(DISTINCT LENGTH(label)) AS n FROM business.items GROUP BY active ORDER BY active NULLS LAST',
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
                distinct_queries.extend([
                    'SELECT COUNT(*) FILTER(WHERE active) AS t,COUNT(*) FILTER(WHERE NOT active) AS f,COUNT(*) FILTER(WHERE active IS NULL) AS z,SUM(id) FILTER(WHERE id<10) AS a,SUM(id) FILTER(WHERE id>10) AS b,SUM(id) AS total FROM business.items',
                    'SELECT active,COUNT(*) FILTER(WHERE id<0) AS n,SUM(id) FILTER(WHERE id<0) AS s,AVG(id) FILTER(WHERE NULL) AS a FROM business.items GROUP BY active ORDER BY active NULLS LAST',
                    'SELECT COUNT(label) FILTER(WHERE active) AS n,COUNT(DISTINCT label) FILTER(WHERE NOT active) AS d,SUM(DISTINCT LENGTH(label)) FILTER(WHERE active) AS s,AVG(DISTINCT LENGTH(label)) FILTER(WHERE NOT active) AS a FROM business.items',
                    'SELECT SUM(price) FILTER(WHERE id=1) AS s,AVG(DISTINCT price) FILTER(WHERE id>1) AS a,MIN(price) FILTER(WHERE id>1) AS lo,MAX(price) FILTER(WHERE id<0) AS hi FROM business.money',
                    'SELECT active,COUNT(*) FILTER(WHERE active) AS n,SUM(id) FILTER(WHERE active) AS s,GROUPING(active) AS g FROM business.items GROUP BY ROLLUP(active) HAVING COUNT(*) FILTER(WHERE active)>=0 ORDER BY g,active NULLS LAST',
                    'SELECT COUNT(*) FILTER(WHERE active) AS n,SUM(id) FILTER(WHERE active) AS s FROM business.items WHERE id<0',
                    'SELECT STDDEV_SAMP(id) FILTER(WHERE id<3) AS s,STDDEV_SAMP(id) FILTER(WHERE id=1) AS single FROM business.items',
                ])
                assert query('SELECT SUM(ABS(CASE WHEN id=0 THEN (-2147483648)::INTEGER ELSE id END)) FILTER(WHERE id>0) AS s FROM business.items')==[['253']]
                assert query('SELECT COUNT(SUBSTRING(label,1,-id)) FILTER(WHERE id<0) AS n FROM business.items')==[['0']]
                rows,errors,_,_=client.query('SELECT COUNT(SUBSTRING(label,1,-id)) FILTER(WHERE id>0) AS n FROM business.items')
                assert errors and 'negative substring length' in errors[0]['M'],(rows,errors)
            for sql in distinct_queries:
                expected=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values')).fetchall()
                actual=query(sql);assert len(actual)==len(expected),(sql,actual,expected)
                for observed,wanted in zip(actual,expected):
                    for value,reference in zip(observed,wanted):
                        if reference is None:assert value is None,(sql,value,reference)
                        elif isinstance(reference,bool):assert value==('t' if reference else 'f'),(sql,value,reference)
                        elif isinstance(reference,(int,float,Decimal)):assert Decimal(value)==Decimal(str(reference)),(sql,value,reference)
                        else:assert value==str(reference),(sql,value,reference)
            assert len(query('SELECT STDDEV_SAMP(DISTINCT id) FROM business.items'))==1
            (root/(args.case+'-acceptance.json')).write_text(json.dumps({'queries':distinct_queries,'workers':[worker_endpoint,peer_endpoint],'partitions':3,'null_empty_duplicates':True},indent=2)+'\n')
            print('PASS '+args.case+' complete groups, mixed domains, NULL/empty/error guards, Join/HAVING/ROLLUP',flush=True)
            return
        if args.case=='text-functions':
            db.execute("CREATE MACRO cspark_c_upper(value) AS translate(value,'abcdefghijklmnopqrstuvwxyz','ABCDEFGHIJKLMNOPQRSTUVWXYZ')")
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
                oracle_sql=sql.replace('UPPER(','cspark_c_upper(').replace('BTRIM(s)',"trim(s,' ')").replace('LTRIM(s)',"ltrim(s,' ')").replace('RTRIM(s)',"rtrim(s,' ')").replace('BTRIM(', 'trim(').replace('OCTET_LENGTH(', 'strlen(').replace('business.items',"read_parquet("+literal(typed)+")")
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
            if args.case!='sql-continuation':return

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
            if args.case!='sql-continuation':return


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
            if args.case!='sql-continuation':return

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
            if args.case!='sql-continuation':return

        if args.case=='sql-continuation':
            print('PASS complete focused SQL continuation: grouping, scalar, correlation, IN and DECIMAL; original nonempty Q32/Q45/Q58/Q92',root);return

        if args.case=='float32':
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
            (root/'float32-acceptance.json').write_text(json.dumps({'queries':real_queries,'binary_cases':len(binary_values),'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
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

        rank_queries=[
            'SELECT id,label,rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items ORDER BY id',
            'SELECT id,rank() OVER (PARTITION BY active ORDER BY label DESC NULLS LAST,id DESC) AS r FROM business.items ORDER BY id',
            'SELECT id,rank() OVER (PARTITION BY label,active ORDER BY day DESC NULLS FIRST) AS r FROM business.items ORDER BY id',
            'SELECT id,rank() OVER () AS r FROM business.money ORDER BY id',
            'SELECT id,rank() OVER (ORDER BY 1) AS r FROM business.money ORDER BY id',
            'SELECT id,rank() OVER (ORDER BY price NULLS FIRST) AS r,rank() OVER (ORDER BY id DESC) AS other FROM business.money ORDER BY id',
            'SELECT id,r FROM (SELECT id,rank() OVER (ORDER BY price NULLS FIRST) AS r FROM business.money) s WHERE r<=2 ORDER BY id',
            'SELECT id,r FROM (SELECT id,rank() OVER (PARTITION BY label ORDER BY id DESC) AS r FROM business.items) s WHERE r<=2 ORDER BY id',
            'SELECT id,r,other FROM (SELECT id,rank() OVER (ORDER BY price NULLS FIRST) AS r,rank() OVER (ORDER BY id DESC) AS other FROM business.money) s WHERE r<=2 AND other<=2 ORDER BY id',
            'SELECT id,r,other FROM (SELECT id,rank() OVER (ORDER BY price NULLS FIRST) AS r,rank() OVER (ORDER BY id DESC) AS other FROM business.money) s WHERE r<=2 OR other<=2 ORDER BY id',
            'SELECT id,rank() OVER (ORDER BY oldrank DESC) AS r FROM (SELECT id,rank() OVER (ORDER BY price) AS oldrank FROM business.money) s ORDER BY id',
            'SELECT id,rank() OVER (ORDER BY id) AS r FROM business.money WHERE id<0 ORDER BY id',
            'SELECT id,r FROM (SELECT id,rank() OVER (ORDER BY id DESC) AS r FROM business.money ORDER BY id DESC LIMIT 2) s ORDER BY id',
        ]
        q49_path=ROOT/'scripts/tpcds/queries/q49.sql';assert hashlib.sha256(q49_path.read_bytes()).hexdigest()==pin['query_sha256']['q49.sql']
        rank_queries.extend([
            'SELECT id,rank() OVER w AS r,dense_rank() OVER w AS dense,row_number() OVER w AS row FROM business.money WINDOW w AS (ORDER BY id) ORDER BY id',
            'SELECT id,dense_rank() OVER (PARTITION BY active ORDER BY label DESC NULLS LAST) AS dense FROM business.items ORDER BY id',
            'SELECT id,row_number() OVER (PARTITION BY active ORDER BY label NULLS FIRST,id DESC) AS row FROM business.items ORDER BY id',
            'SELECT id,dense_rank() OVER () AS dense FROM business.money ORDER BY id',
            'SELECT id,dense FROM (SELECT id,dense_rank() OVER (ORDER BY price) AS dense FROM business.money) s WHERE dense<=2 ORDER BY id',
            'SELECT id,row FROM (SELECT id,row_number() OVER (ORDER BY id DESC) AS row FROM business.money) s WHERE row<=2 ORDER BY id',
            'SELECT id,dense,row FROM (SELECT id,dense_rank() OVER (ORDER BY price) AS dense,row_number() OVER (ORDER BY id DESC) AS row FROM business.money) s WHERE dense<=2 OR row<=2 ORDER BY id',
            'SELECT id,row_number() OVER (ORDER BY id) AS row FROM business.money WHERE id<0 ORDER BY id',
            'SELECT id,sum(row) OVER (ORDER BY id) AS total,stddev_samp(row) OVER () AS deviation FROM (SELECT id,row_number() OVER (ORDER BY id) AS row FROM business.money) s ORDER BY id',
        ])
        rank_queries.append(q49_path.read_text())
        for sql in rank_queries:
            oracle=sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")
            expected=db.execute(oracle).fetchall();actual=query(sql)
            assert len(actual)==len(expected),(sql,actual,expected)
            for observed,wanted in zip(actual,expected):
                assert len(observed)==len(wanted),(sql,actual,expected)
                for got,value in zip(observed,wanted):
                    assert (got is None if value is None else float(got)==value if isinstance(value,float) else got==(format(value,'f') if isinstance(value,Decimal) else str(value))),(sql,actual,expected)
        assert len(actual)==9 and {int(row[3]) for row in actual}=={1,3} and {int(row[4]) for row in actual}=={1,3},actual
        assert [float(r[0]) for r in query('SELECT percent_rank() OVER (ORDER BY id) FROM business.money ORDER BY id')]==[0.0,0.5,1.0]
        assert Counter(map(tuple,query('SELECT ntile(2) OVER (ORDER BY id) FROM business.money')))==Counter({('1',):2,('2',):1})
        if args.case in ('rank-window','mixed-window'):
            print('PASS focused resident rank: peer gaps, NULL/directions, multiple windows, pushed filters/OR/AND, nesting/LIMIT, original nonempty Q49',root);return

        window_queries=[
            'SELECT id,price,sum(price) OVER () AS total,count(price) OVER () AS nonnull,count(*) OVER () AS rows FROM business.money ORDER BY id',
            'SELECT id,label,day,sum(amount) OVER (PARTITION BY label) AS total,count(*) OVER (PARTITION BY label) AS rows,min(day) OVER (PARTITION BY label) AS first_day,max(label) OVER (PARTITION BY label) AS last_label FROM business.items ORDER BY id',
            'SELECT id,sum(amount) OVER (PARTITION BY label,active) AS total FROM business.items ORDER BY id',
            "SELECT id,sum(amount) OVER (PARTITION BY COALESCE(label,'missing')) AS total FROM business.items ORDER BY id",
            'SELECT id,sum(price) OVER () AS total FROM business.money WHERE id<0 ORDER BY id',
            'SELECT id,sum(price) OVER () AS total,count(price) OVER () AS nonnull FROM business.money WHERE id=3 ORDER BY id',
            'SELECT id,sum(price) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total FROM business.money ORDER BY id',
            'SELECT id,sum(price) OVER w AS total,count(*) OVER w AS rows FROM business.money WINDOW w AS (PARTITION BY id) ORDER BY id',
            'SELECT id,sum(price) OVER () AS total,sum(price) OVER (PARTITION BY id) AS subtotal FROM business.money ORDER BY id',
            'SELECT id,total FROM (SELECT id,sum(price) OVER () AS total FROM business.money ORDER BY id DESC LIMIT 2) s WHERE total>0 ORDER BY id',
            'SELECT id,sum(price) OVER () AS total,sum(price) OVER ()+1 AS more FROM business.money ORDER BY id',
            'SELECT id,sum(total) OVER () AS total FROM (SELECT id,sum(price) AS total FROM business.money GROUP BY id) s ORDER BY id',
            'SELECT id,sum(mean) OVER () AS total FROM (SELECT id,avg(price) AS mean FROM business.money GROUP BY id) s ORDER BY id',
        ]
        window_queries.extend([
            'SELECT id,avg(price) OVER () AS mean FROM business.money ORDER BY id',
            'SELECT id,avg(id) OVER (PARTITION BY label) AS mean,avg(amount) OVER (PARTITION BY label,active) AS other_mean FROM business.items ORDER BY id',
            'SELECT value,avg(value) OVER () AS mean FROM business.floating ORDER BY value NULLS FIRST',
            'SELECT id,avg(wide) OVER () AS wide_mean,avg(fraction) OVER () AS fraction_mean FROM business.money ORDER BY id',
            'SELECT id,avg(price) OVER () AS mean FROM business.money WHERE id=3 ORDER BY id',
            'SELECT id,avg(price) OVER () AS mean FROM business.money WHERE id<0 ORDER BY id',
            'SELECT id,avg(price) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS mean FROM business.money ORDER BY id',
            'SELECT id,avg(price) OVER w AS mean,avg(price) OVER w+1 AS other FROM business.money WINDOW w AS (PARTITION BY id) ORDER BY id',
            'SELECT id,avg(total) OVER () AS mean FROM (SELECT id,sum(price) AS total FROM business.money GROUP BY id) s ORDER BY id',
            'SELECT id,avg(mean) OVER () AS mean FROM (SELECT id,avg(price) AS mean FROM business.money GROUP BY id) s ORDER BY id',
            'SELECT id,mean FROM (SELECT id,avg(price) OVER () AS mean FROM business.money ORDER BY id DESC LIMIT 2) s WHERE mean>0 ORDER BY id',
            'SELECT sum(abs(price)) AS total,avg(abs(price)) AS mean FROM business.money',
            'SELECT abs(id-2) AS magnitude,sum(price) AS total FROM business.money GROUP BY abs(id-2) ORDER BY magnitude',
            'SELECT id,abs(price) AS magnitude,abs(wide) AS wide_magnitude,abs(fraction) AS fraction_magnitude FROM business.money ORDER BY id',
            'SELECT id,abs(id-5) AS magnitude,abs(amount-50) AS other FROM business.items ORDER BY id',
            'SELECT value,abs(value) AS magnitude FROM business.floating ORDER BY value NULLS FIRST',
        ])
        cumulative_queries=[
            'SELECT id,sum(price) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total,count(price) OVER (ORDER BY id) AS n,avg(price) OVER (ORDER BY id) AS mean FROM business.money ORDER BY id',
            'SELECT id,sum(amount) OVER (PARTITION BY active ORDER BY label NULLS FIRST) AS total,count(*) OVER (PARTITION BY active ORDER BY label NULLS FIRST) AS n FROM business.items ORDER BY id',
            'SELECT id,sum(amount) OVER (PARTITION BY label ORDER BY day DESC NULLS LAST,id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total FROM business.items ORDER BY id',
            'SELECT id,min(day) OVER (ORDER BY label NULLS FIRST) AS first_day,max(label) OVER (ORDER BY day DESC NULLS FIRST) AS last_label FROM business.items ORDER BY id',
            'SELECT id,sum(price) OVER (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total FROM business.money ORDER BY id',
            'SELECT id,sum(price) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total FROM business.money WHERE id=3 ORDER BY id',
            'SELECT id,sum(price) OVER (ORDER BY id) AS total FROM business.money WHERE id<0 ORDER BY id',
            'SELECT id,total,rank() OVER (ORDER BY total DESC) AS r FROM (SELECT id,sum(price) OVER (ORDER BY id) AS total FROM business.money) s ORDER BY id',
            'SELECT id,sum(r) OVER (ORDER BY id) AS total FROM (SELECT id,rank() OVER (ORDER BY price) AS r FROM business.money) s ORDER BY id',
            'SELECT id,stddev_samp(price) OVER () AS deviation,stddev_samp(price) OVER (ORDER BY id) AS running_deviation FROM business.money ORDER BY id',
            'SELECT id,stddev_samp(price) OVER (PARTITION BY id) AS deviation FROM business.money ORDER BY id',
        ]
        q51_path=ROOT/'scripts/tpcds/queries/q51.sql';assert hashlib.sha256(q51_path.read_bytes()).hexdigest()==pin['query_sha256']['q51.sql']
        cumulative_queries.append(q51_path.read_text())
        window_queries.extend(cumulative_queries)
        q63_path=ROOT/'scripts/tpcds/queries/q63.sql';assert hashlib.sha256(q63_path.read_bytes()).hexdigest()==pin['query_sha256']['q63.sql']
        window_queries.append(q63_path.read_text())
        window_queries.extend([
            'SELECT id,sum(price) OVER (ORDER BY id GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.money ORDER BY id',
            'SELECT id,sum(price) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM business.money ORDER BY id',
            'SELECT id,sum(price) OVER (ORDER BY 1 GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM business.money ORDER BY id',
            'SELECT id,sum(price) OVER (ORDER BY 1 GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP),count(*) OVER (ORDER BY 1 GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM business.money ORDER BY id',
        ])
        q12_path=ROOT/'scripts/tpcds/queries/q12.sql';assert hashlib.sha256(q12_path.read_bytes()).hexdigest()==pin['query_sha256']['q12.sql']
        window_queries.append(q12_path.read_text())
        for sql in window_queries:
            oracle=sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")").replace('business.floating','floating')
            expected=db.execute(oracle).fetchall();actual=query(sql)
            assert len(actual)==len(expected),(sql,actual,expected)
            for observed,wanted in zip(actual,expected):
                assert len(observed)==len(wanted),(sql,actual,expected)
                for got,value in zip(observed,wanted):
                    assert (got is None if value is None else float(got)==value if isinstance(value,float) else got==(format(value,'f') if isinstance(value,Decimal) else str(value))),(sql,actual,expected)
        assert len(actual)==2 and [float(row[-1]) for row in actual]==[80.0,20.0]
        assert query('SELECT sum(price) FILTER (WHERE id=1) OVER () FROM business.money')==[['12.34']]*3
        failed('SELECT sum(price) OVER (GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.money','42P20')
        q63_rows=query(q63_path.read_text());assert len(q63_rows)==3 and [float(row[-1]) for row in q63_rows]==[40.0,40.0,40.0],q63_rows
        for sql in ['SELECT abs(CAST(-2147483647-id AS INTEGER)) FROM business.items WHERE id=1',
                    "SELECT abs(CAST('-9223372036854775808' AS BIGINT)+id-1) FROM business.money WHERE id=1"]:
            rows,errors,_,_=client.query(sql);assert not rows and errors and ('abs' in errors[0]['M'].lower() or 'out of range' in errors[0]['M'].lower()),(sql,rows,errors)
        q51_rows=query(q51_path.read_text());assert len(q51_rows)==2 and [float(row[4]) for row in q51_rows]==[15.0,85.0],q51_rows
        if args.case in ('window-aggregate','cumulative-window','rows-frame'):
            print('PASS focused resident whole/cumulative ROWS/RANGE/statistical windows and original Q51: SUM/COUNT/MIN/MAX/AVG and ABS, NULL/empty/duplicates, types/overflow, nested scopes, frames, original nonempty Q12/Q63',root);return

        set_queries=[]
        for operation in ['INTERSECT','INTERSECT ALL','EXCEPT','EXCEPT ALL']:
            for left,right in [
                ('SELECT label,day FROM business.items WHERE id<10','SELECT label,day FROM business.items WHERE id<4'),
                ('SELECT price FROM business.money','SELECT price FROM business.money WHERE id<>2'),
                ('SELECT price FROM business.money WHERE id<0','SELECT price FROM business.money'),
                ('SELECT price FROM business.money','SELECT price FROM business.money WHERE id<0'),
                ('SELECT price FROM business.money WHERE id<0','SELECT price FROM business.money WHERE id<0'),
                ('SELECT wide,fraction FROM business.money','SELECT wide,fraction FROM business.money WHERE id<>2'),
                ('SELECT id FROM business.items WHERE id<4','SELECT id FROM business.money WHERE id<3'),
                ('SELECT price FROM business.money ORDER BY id DESC LIMIT 2','SELECT price FROM business.money ORDER BY id LIMIT 2'),
            ]:
                set_queries.append('SELECT * FROM (('+left+') '+operation+' ('+right+')) s ORDER BY 1 NULLS FIRST,2 NULLS FIRST' if 'label,day' in left or 'wide,fraction' in left else 'SELECT * FROM (('+left+') '+operation+' ('+right+')) s ORDER BY 1 NULLS FIRST LIMIT 10 OFFSET 0')
        set_queries.extend([
            'SELECT * FROM ((SELECT label FROM business.items INTERSECT SELECT label FROM business.items WHERE id<4) EXCEPT SELECT label FROM business.items WHERE id<1) s ORDER BY 1 NULLS FIRST',
            'SELECT * FROM ((SELECT price FROM business.money EXCEPT SELECT price FROM business.money WHERE id<2) UNION ALL SELECT price FROM business.money WHERE id=1) s ORDER BY 1 NULLS FIRST',
        ])
        # PG may choose a hash or sorted SetOp and reorder INTERSECT children.
        # Both translate to the same owned relation with semantic left/right.
        for hashagg in ['on','off']:
            query('SET enable_hashagg='+hashagg)
            for sql in set_queries:
                oracle=sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(hashagg,sql,actual,expected)
        query('SET enable_hashagg=on')
        if args.case=='set-operations':
            print('PASS focused resident sets: DISTINCT/ALL, NULL/duplicates/empty, DECIMAL/types, nested sets and LIMIT, hash/sort PG shapes',root);return

        outer_queries=[
            'SELECT a.id AS a,b.id AS b,b.price FROM business.money a LEFT JOIN business.money b ON a.id=b.id AND b.price>0 ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON a.id=b.id AND b.id<2 WHERE b.id IS NULL OR a.id=1 ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id,1 AS literal,b.flag FROM business.money a LEFT JOIN (SELECT id,1 AS flag FROM business.money WHERE id=1) b ON a.id=b.id ORDER BY a.id',
            'SELECT a.id,b.flag FROM business.money a LEFT JOIN (SELECT id,1 AS flag FROM business.money WHERE id=1) b ON a.id=b.id ORDER BY a.id',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON a.price>b.price ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON CASE WHEN a.id=1 THEN NULL::BOOLEAN ELSE a.id=b.id END ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a RIGHT JOIN business.money b ON a.id=b.id AND b.price>a.price+100000 ORDER BY b.id',
            'SELECT a.id AS a,b.id AS b FROM business.money a FULL JOIN business.money b ON a.id=b.id AND b.price>a.price+100000 ORDER BY a.id NULLS FIRST,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money WHERE id<2) a FULL JOIN business.money b ON a.id=b.id ORDER BY a.id NULLS FIRST,b.id NULLS FIRST',
            'SELECT a.id,a.flag AS aflag,b.flag AS bflag FROM (SELECT id,1 AS flag FROM business.money WHERE id<2) a FULL JOIN (SELECT id,2 AS flag FROM business.money WHERE id>1) b ON a.id=b.id ORDER BY a.id NULLS FIRST,b.flag NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN (SELECT id FROM business.money WHERE id<0) b ON a.id=b.id ORDER BY a.id',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money WHERE id<0) a FULL JOIN business.money b ON a.id=b.id ORDER BY b.id',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money ORDER BY id DESC LIMIT 2) a LEFT JOIN (SELECT id FROM business.money ORDER BY id LIMIT 1) b ON a.id=b.id ORDER BY a.id LIMIT 2',
        ]
        outer_queries.extend([
            'SELECT a.id AS id FROM business.money a LEFT JOIN business.money b ON a.id=b.id AND b.price>0 WHERE b.id IS NULL ORDER BY a.id',
            'SELECT b.id AS id FROM business.money a RIGHT JOIN business.money b ON a.id=b.id AND a.price>0 WHERE a.id IS NULL ORDER BY b.id',
            'SELECT id,day+id AS after_day,day-id AS before_day FROM business.items ORDER BY id',
            'SELECT id,day+CASE WHEN active THEN id ELSE NULL::INTEGER END AS after_day FROM business.items ORDER BY id',
        ])
        for sql in outer_queries:
            expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
            actual=query(sql);assert actual==expected,(sql,actual,expected)
        assert Counter(map(tuple,query('SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON NULL')))==Counter([('1',None),('2',None),('3',None)])
        if args.case=='outer-joins':
            print('PASS focused resident outer joins: ON/WHERE, constant slots, NULL/empty, preserved sides, nested LIMIT',root);return

        operator_queries=[
            'SELECT s.id,s.x*1.5 AS product FROM (SELECT user_id AS id,CAST(1.2*2.4 AS NUMERIC(10,3)) AS x FROM orders WHERE user_id<3 ORDER BY user_id LIMIT 2) s ORDER BY s.id',
            'SELECT CASE s.x WHEN 1 THEN 7 ELSE 9 END AS chosen FROM (SELECT 2/2 AS x FROM orders WHERE user_id=1) s',
            'SELECT CASE s.x WHEN 1 THEN 7 ELSE 9 END AS chosen FROM (SELECT amount/2 AS x,user_id FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT s.x,s.y FROM (SELECT user_id,user_id+1 AS user_id FROM orders WHERE user_id<4) s(x,y) ORDER BY s.x',
            'WITH s AS NOT MATERIALIZED (SELECT user_id,amount FROM orders WHERE user_id<8) SELECT a.user_id FROM s a JOIN s b ON a.user_id=b.user_id ORDER BY a.user_id',
            'SELECT s.mean FROM (SELECT AVG(price) AS mean FROM business.money) s WHERE s.mean IS NOT NULL',
            'SELECT SUM(s.x) AS total,AVG(s.x) AS mean FROM (SELECT amount/3 AS x FROM orders WHERE user_id<8) s',
            'SELECT s.id,s.product*1.5 AS product FROM (SELECT id,price*1.5 AS product FROM business.money) s ORDER BY id',
            'SELECT CAST(s.x AS NUMERIC(20,3)) AS value FROM (SELECT amount/3 AS x,user_id FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT s.user_id,s.amount FROM (SELECT user_id,amount FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT s.id,s.product FROM (SELECT id,price*1.5 AS product FROM business.money ORDER BY price DESC NULLS FIRST,id LIMIT 3) s ORDER BY id',
            'SELECT s.user_id,s.mean FROM (SELECT user_id,AVG(amount) AS mean FROM orders GROUP BY user_id ORDER BY user_id DESC LIMIT 5) s WHERE s.mean IS NOT NULL ORDER BY user_id',
            'SELECT s.user_id FROM (SELECT user_id FROM orders ORDER BY user_id DESC LIMIT 9 OFFSET 2) s ORDER BY user_id LIMIT 3 OFFSET 1',
            'SELECT s.user_id FROM (SELECT user_id FROM orders ORDER BY user_id DESC LIMIT 0) s ORDER BY user_id',
            'SELECT a.user_id AS left_id,b.user_id AS right_id FROM (SELECT user_id,amount FROM orders ORDER BY user_id LIMIT 8) a JOIN (SELECT user_id,amount FROM orders ORDER BY user_id DESC LIMIT 1000) b ON a.user_id=b.user_id AND a.amount=b.amount ORDER BY a.user_id',
            'WITH s AS (SELECT user_id,amount FROM orders WHERE user_id<8) SELECT user_id,amount FROM s ORDER BY user_id',
            'WITH s AS (SELECT user_id,AVG(amount) AS mean FROM orders GROUP BY user_id ORDER BY user_id DESC LIMIT 5), t AS (SELECT user_id,mean/2 AS half FROM s) SELECT user_id,half FROM t ORDER BY user_id',
            'WITH s(x,y) AS (SELECT id,price FROM business.money) SELECT x,y FROM s ORDER BY x',
            'SELECT s.x,s.y FROM (SELECT id,price FROM business.money) s(x,y) ORDER BY s.x',
            'WITH s AS (SELECT user_id FROM orders WHERE user_id<4) SELECT t.user_id FROM (WITH s AS (SELECT user_id FROM orders WHERE user_id>1995) SELECT user_id FROM s) t ORDER BY user_id',
            'WITH s AS NOT MATERIALIZED (SELECT id,price*1.5 AS price FROM business.money) SELECT id,price FROM s ORDER BY id',
            'SELECT s.mean FROM (SELECT AVG(price) AS mean FROM business.money WHERE id>100) s',
            'SELECT s.x,s.x+1 AS y FROM (SELECT amount/3 AS x,user_id FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT user_id,amount IN (1,2,NULL) AS member,amount NOT IN (1,2,NULL) AS absent,NOT (amount>2) AS negated FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT user_id,user_id IN (amount,1,NULL) AS member FROM orders WHERE user_id<8 ORDER BY user_id',
            "SELECT id,NOT active AS negated,label IN ('你好','other',NULL) AS member FROM business.items ORDER BY id",
            "SELECT id,SUBSTRING(label,1,1) AS first,SUBSTRING(label,2) AS suffix,SUBSTRING(label,1,0) AS empty,CONCAT(label,',',label) AS joined FROM business.items ORDER BY id",
            "SELECT id,label LIKE '你_' AS matched,label NOT LIKE '你%' AS absent,CONCAT(label,'_%') LIKE '%!_!%' ESCAPE '!' AS escaped FROM business.items ORDER BY id",
            "SELECT id,CONCAT(label,NULL) AS joined,CONCAT(NULL,NULL) AS empty FROM business.items ORDER BY id",

            'SELECT user_id,amount FROM orders ORDER BY amount ASC NULLS FIRST,user_id DESC LIMIT 11 OFFSET 3',
            'SELECT user_id FROM orders ORDER BY user_id DESC LIMIT 0',
            'SELECT user_id FROM orders ORDER BY user_id LIMIT 5 OFFSET 2000',
            'SELECT id,price FROM business.money ORDER BY price DESC NULLS FIRST,id',
            'SELECT 1.2*2.4 AS constant FROM orders WHERE user_id=1',
            'SELECT CAST(1.2 AS NUMERIC(10,3)) AS constant FROM orders WHERE user_id=1',
            'SELECT user_id+2 AS plus,amount-3 AS minus,amount*2 AS product,amount/3 AS quotient FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT id,price*1.5 AS product,CAST(price AS DECIMAL(20,3)) AS widened,CAST(price AS DOUBLE PRECISION) AS floating FROM business.money ORDER BY id',
            'SELECT user_id,CASE WHEN amount IS NULL THEN CAST(NULL AS DOUBLE PRECISION) WHEN amount=0 THEN 0 ELSE amount/amount END AS chosen FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT CASE WHEN amount IS NULL THEN CAST(NULL AS DOUBLE PRECISION) ELSE amount END AS chosen FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT CASE WHEN COUNT(*)>0 THEN COUNT(*) ELSE 0 END AS n FROM orders',
            'SELECT CASE id WHEN 1 THEN price WHEN 2 THEN -price ELSE CAST(NULL AS DECIMAL(18,2)) END AS chosen FROM business.money ORDER BY id',
            'SELECT AVG(amount) AS mean,SUM(amount+1) AS total FROM orders WHERE user_id<13',
            'SELECT AVG(price) AS mean FROM business.money',
            'SELECT value FROM business.floating ORDER BY value NULLS FIRST',
            'SELECT CAST(value AS BIGINT) AS rounded FROM business.floating ORDER BY value NULLS FIRST',
            'SELECT AVG(value) AS mean,SUM(value) AS total FROM business.floating',
            'SELECT CASE WHEN id<0 THEN wide+wide ELSE wide END AS chosen FROM business.money ORDER BY id',
            'SELECT user_id,CAST(user_id AS DOUBLE PRECISION)/(user_id-1) AS value FROM orders WHERE user_id<3 ORDER BY user_id',
            'SELECT AVG(price) AS mean FROM business.money WHERE id>10',
            'SELECT user_id,AVG(amount) AS mean FROM orders WHERE user_id<8 GROUP BY user_id HAVING AVG(amount)>1 ORDER BY mean,user_id',
            'SELECT user_id,COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY user_id DESC LIMIT 5',
            'SELECT amount,user_id,SUM(user_id) AS total FROM orders WHERE amount=1 GROUP BY amount,user_id ORDER BY user_id',
            'SELECT active,label,COUNT(*) AS n FROM business.items GROUP BY active,label ORDER BY active NULLS FIRST,label NULLS LAST',
            'SELECT a.user_id FROM orders a JOIN orders b ON a.user_id=b.user_id AND a.amount=b.amount JOIN orders c ON b.user_id=c.user_id WHERE a.user_id<10 ORDER BY a.user_id']
        for sql in operator_queries:
            oracle=db.execute(sql.replace('ROUND(value)','round_even(value,0)').replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.floating','floating'))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            def equal_cell(a,b,is_float):
                if a==b:return True
                if a is None or b is None or not is_float:return False
                try:
                    x,y=float(a),float(b)
                    return x==y or (math.isnan(x) and math.isnan(y)) or (math.isfinite(x) and math.isfinite(y) and abs(x-y)<=1e-12*max(1,abs(y)))
                except ValueError:return False
            equal=len(actual)==len(expected) and all(len(a)==len(b) and all(equal_cell(x,y,f) for x,y,f in zip(a,b,floating)) for a,b in zip(actual,expected))
            if not equal:
                (root/'operator-mismatch.bound').write_text(query('SELECT pg_catalog.cspark_compile('+literal(sql)+')')[0][0])
            assert equal,(sql,actual,expected)
        union_queries=[
            'SELECT user_id AS x FROM orders WHERE user_id<3 UNION ALL SELECT user_id AS other FROM orders WHERE user_id<3 ORDER BY x',
            '(SELECT user_id AS x FROM orders ORDER BY user_id DESC LIMIT 2) UNION ALL (SELECT user_id FROM orders ORDER BY user_id LIMIT 3) ORDER BY x DESC LIMIT 4 OFFSET 1',
            '(SELECT user_id AS x FROM orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 2) UNION ALL (SELECT user_id FROM orders WHERE user_id<2) ORDER BY x',
            'SELECT s.x FROM (SELECT amount AS x FROM orders WHERE user_id<4 UNION ALL SELECT amount FROM orders WHERE user_id<4) s ORDER BY s.x NULLS FIRST',
            'SELECT CAST(id AS INTEGER) AS x FROM business.money UNION ALL SELECT id FROM business.money ORDER BY x',
            'SELECT CAST(price AS DECIMAL(12,3)) AS x FROM business.money UNION ALL SELECT CAST(price AS DECIMAL(18,4)) FROM business.money ORDER BY x NULLS FIRST',
            'SELECT SUM(user_id) AS x FROM orders WHERE user_id<3 UNION ALL SELECT SUM(amount) FROM orders WHERE user_id<3 ORDER BY x',
            'SELECT AVG(amount) AS x FROM orders WHERE user_id<3 UNION ALL SELECT AVG(amount) FROM orders WHERE user_id<4 ORDER BY x',
            'SELECT user_id AS x FROM orders WHERE user_id<0 UNION ALL SELECT user_id FROM orders WHERE user_id<2 ORDER BY x',
            'SELECT CAST(NULL AS BIGINT) AS x FROM orders WHERE user_id<2 UNION ALL SELECT user_id FROM orders WHERE user_id<2 ORDER BY x NULLS FIRST',
            'SELECT label,active,day FROM business.items WHERE id<2 UNION ALL SELECT label,active,day FROM business.items WHERE id<2 ORDER BY label NULLS FIRST,active NULLS FIRST,day',

            'WITH s AS (SELECT user_id AS x FROM orders WHERE user_id<2 UNION ALL SELECT user_id FROM orders WHERE user_id<2) SELECT x,COUNT(*) AS n FROM s GROUP BY x ORDER BY x',
        ]
        for sql in union_queries:
            oracle=db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")"))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            assert len(actual)==len(expected) and all(all(equal_cell(a,b,f) for a,b,f in zip(row,want,floating)) for row,want in zip(actual,expected)),(sql,actual,expected)
        for sql in [
            "SELECT id,LOWER(CONCAT('AbCÉ',label)) AS x FROM business.items WHERE id<3 ORDER BY id",
            "SELECT id,LOWER('AbCÉ') AS constant,LOWER(CONCAT('AbCÉ',SUBSTRING(label,1,0))) AS value FROM business.items WHERE id=1",
            "SELECT id,LOWER(label) AS x FROM business.items WHERE id<3 ORDER BY id",
            "SELECT id,ROUND(price) AS x,ROUND(price,1) AS y,ROUND(price,-1) AS z FROM business.money ORDER BY id",
            "SELECT value,ROUND(value) AS x FROM business.floating ORDER BY value NULLS FIRST",
            "SELECT user_id,ROUND(user_id) AS x,ROUND(user_id,-1) AS y FROM orders WHERE user_id<12 ORDER BY user_id",
        ]:
            oracle=db.execute(sql.replace('ROUND(value)','round_even(value,0)').replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.floating','floating'))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            assert len(actual)==len(expected) and all(all(equal_cell(a,b,f) for a,b,f in zip(row,want,floating)) for row,want in zip(actual,expected)),(sql,actual,expected)
        for sql in [
            "SELECT DISTINCT label FROM business.items ORDER BY label NULLS FIRST",
            "SELECT DISTINCT active,label FROM business.items ORDER BY active NULLS FIRST,label NULLS FIRST",
            "SELECT DISTINCT price FROM business.money WHERE id<0 ORDER BY price",
            "SELECT DISTINCT x FROM (SELECT user_id AS x FROM orders WHERE user_id<3 UNION ALL SELECT user_id FROM orders WHERE user_id<3) s ORDER BY x DESC LIMIT 2 OFFSET 1",
            "SELECT DISTINCT COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY n",
            "SELECT DISTINCT COUNT(*) AS n FROM orders GROUP BY user_id",
            "SELECT user_id AS x FROM orders WHERE user_id<3 UNION SELECT user_id FROM orders WHERE user_id<3 ORDER BY x DESC LIMIT 2",
            "SELECT label FROM business.items UNION SELECT label FROM business.items ORDER BY label NULLS FIRST",
            "SELECT price AS x FROM business.money UNION SELECT amount AS x FROM orders WHERE user_id<3 ORDER BY x NULLS FIRST",
            "SELECT id AS x FROM business.items WHERE id<3 UNION SELECT user_id FROM orders WHERE user_id<3 ORDER BY x",
            "SELECT a.id FROM business.items a JOIN business.items b ON a.id=b.id WHERE (a.label='你好' AND a.label=b.label) OR (a.label='other' AND a.label=b.label) ORDER BY a.id",
            "SELECT DISTINCT ROUND(price/3,1) AS n FROM business.money ORDER BY n NULLS FIRST",
        ]:
            oracle=db.execute(sql.replace('ROUND(value)','round_even(value,0)').replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.date_values','date_values'))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            assert len(actual)==len(expected) and all(all(equal_cell(a,b,f) for a,b,f in zip(row,want,floating)) for row,want in zip(actual,expected)),(sql,actual,expected)
        round_error=native_baseline('SELECT ROUND(price,CAST(id AS INTEGER)) FROM business.money')
        assert round_error['sqlstate']=='XX000' and round_error['message']=='must be a constant expression',round_error
        assert query('SELECT DISTINCT ON (user_id) user_id,amount FROM orders ORDER BY user_id,amount LIMIT 3')==[['0',None],['1','1'],['2','2']]
        assert query('SELECT ROUND(CAST(2.5 AS DOUBLE PRECISION)) AS constant,ROUND(value) AS value FROM business.floating ORDER BY value NULLS FIRST')==[['2',None],['2','-2'],['2','2']]
        for sql in [
            'SELECT COUNT(DISTINCT amount) AS ndv,COUNT(amount) AS n,STDDEV_SAMP(amount) AS sd,SUM(amount) AS total,AVG(amount) AS mean FROM orders WHERE user_id<8',
            'SELECT COUNT(DISTINCT label) AS labels,COUNT(DISTINCT active) AS flags,COUNT(DISTINCT day) AS days FROM business.items',
            'SELECT label,COUNT(DISTINCT amount) AS ndv,COUNT(DISTINCT id) AS ids,STDDEV_SAMP(amount) AS sd,COUNT(*) AS n FROM business.items GROUP BY label ORDER BY label NULLS FIRST',
            'SELECT label,active,COUNT(DISTINCT amount) AS ndv,STDDEV_SAMP(amount) AS sd FROM business.items GROUP BY label,active HAVING COUNT(DISTINCT amount)>1 ORDER BY label NULLS FIRST,active NULLS FIRST',
            'SELECT COUNT(DISTINCT price) AS ndv,STDDEV_SAMP(price) AS sd,COUNT(price) AS n FROM business.money',
            'SELECT COUNT(DISTINCT value) AS ndv,STDDEV_SAMP(value) AS sd FROM business.floating',
            'SELECT COUNT(DISTINCT wide) AS wide,COUNT(DISTINCT fraction) AS fraction FROM business.money',
            'SELECT COUNT(DISTINCT CASE WHEN id=1 THEN wide ELSE CAST(99999999999999999999999999999999999998 AS NUMERIC(38,0)) END) AS exact_ndv FROM business.money',
            'SELECT COUNT(DISTINCT price) AS ndv,STDDEV_SAMP(price) AS sd FROM business.money WHERE id=3',
            'SELECT COUNT(DISTINCT price) AS ndv,STDDEV_SAMP(price) AS sd FROM business.money WHERE id=1',
            'SELECT COUNT(DISTINCT price) AS ndv,STDDEV_SAMP(price) AS sd FROM business.money WHERE id<0',
            'SELECT COUNT(DISTINCT id/2) AS ndv,STDDEV_SAMP(price/2) AS sd FROM business.money',
            'WITH s AS (SELECT user_id,amount FROM orders UNION ALL SELECT user_id,amount FROM orders) SELECT COUNT(DISTINCT amount) AS ndv,COUNT(amount) AS n,STDDEV_SAMP(amount) AS sd FROM s WHERE user_id<8',
            'SELECT id,COUNT(DISTINCT price) AS ndv,STDDEV_SAMP(price) AS sd FROM business.money GROUP BY id ORDER BY id DESC LIMIT 2',
        ]:
            oracle=db.execute(sql.replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.floating','floating'))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in oracle.fetchall()]
            # BOOLEAN grouping output uses PG wire text.
            expected=[['t' if value=='True' else 'f' if value=='False' else value for value in row] for row in expected]
            actual=query(sql)
            assert len(actual)==len(expected) and all(all(equal_cell(a,b,f) for a,b,f in zip(row,want,floating)) for row,want in zip(actual,expected)),(sql,actual,expected)
        for sql in ['SELECT SUM(DISTINCT amount) FROM orders','SELECT STDDEV_SAMP(DISTINCT amount) FROM orders','SELECT COUNT(DISTINCT amount) FILTER (WHERE user_id<2) FROM orders']:
            expected=db.execute(sql).fetchall();actual=query(sql)
            assert len(actual)==len(expected) and all(all((v is None and reference is None) or (v is not None and reference is not None and math.isclose(float(v),float(reference),rel_tol=1e-9,abs_tol=1e-12)) for v,reference in zip(row,wanted)) for row,wanted in zip(actual,expected)),(sql,actual,expected)
        for sql in ['SELECT COUNT(DISTINCT (user_id,amount)) FROM orders']:
            _,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='0A000',(sql,errors)
        for literal_value in ['NaN','Infinity']:
            sql="SELECT STDDEV_SAMP(CASE WHEN id=1 THEN CAST('"+literal_value+"' AS DOUBLE PRECISION) ELSE price END) FROM business.money"
            rows,errors,_,_=client.query(sql)
            assert not errors and len(rows)==1 and math.isnan(float(rows[0][0])),(sql,rows,errors)
        for sql in [
            'SELECT AVG(price) AS price,AVG(fraction) AS fraction,AVG(wide) AS wide FROM business.money',
            'SELECT a.id AS a,b.id AS b,a.price AS price,b.price AS other FROM business.money a CROSS JOIN business.money b ORDER BY a.id,b.id',
            'SELECT a.id AS a,b.id AS b FROM business.money a JOIN business.money b ON a.price>b.price ORDER BY a.id,b.id',
            'SELECT a.id AS a,b.id AS b FROM business.money a CROSS JOIN (SELECT id FROM business.money WHERE id<0) b ORDER BY a.id,b.id',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money WHERE id<0) a CROSS JOIN business.money b ORDER BY a.id,b.id',
            'SELECT a.n AS n,b.mean AS mean FROM (SELECT COUNT(*) AS n FROM orders WHERE user_id<0) a CROSS JOIN (SELECT AVG(amount) AS mean FROM orders WHERE user_id<0) b',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money ORDER BY id DESC LIMIT 2) a CROSS JOIN (SELECT id FROM business.money ORDER BY id LIMIT 2) b ORDER BY a.id,b.id LIMIT 3',
        ]:
            oracle=db.execute(sql.replace('business.money','money').replace('business.date_values','date_values'))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            assert len(actual)==len(expected) and all(len(row)==len(want) and all(equal_cell(a,b,f) for a,b,f in zip(row,want,floating)) for row,want in zip(actual,expected)),(sql,actual,expected)
        query('PREPARE complete_agg(bigint) AS SELECT COUNT(DISTINCT amount),STDDEV_SAMP(amount) FROM orders WHERE user_id<$1')
        assert query('EXECUTE complete_agg(2)')==[['1',None]]
        assert query('EXECUTE complete_agg(0)')==[['0',None]]
        query('DEALLOCATE complete_agg')
        query('PREPARE scalar_round(integer) AS SELECT id,ROUND(price/1,$1) AS x FROM business.money ORDER BY id')
        actual=query('EXECUTE scalar_round(0)')
        expected=[['1','12'],['2','0'],['3',None]]
        assert len(actual)==3 and all(a[0]==b[0] and equal_cell(a[1],b[1],True) for a,b in zip(actual,expected)),actual
        assert query('EXECUTE scalar_round(NULL)')==[['1',None],['2',None],['3',None]]
        query('DEALLOCATE scalar_round')
        query('PREPARE union_bound(bigint) AS SELECT user_id AS x FROM orders WHERE user_id<$1 UNION ALL SELECT user_id FROM orders WHERE user_id<$1 ORDER BY x LIMIT 5')
        assert query('EXECUTE union_bound(2)')==[['0'],['0'],['1'],['1']]
        assert query('EXECUTE union_bound(1)')==[['0'],['0']]
        query('DEALLOCATE union_bound')
        for sql in ['SELECT user_id FROM orders INTERSECT SELECT user_id FROM orders','SELECT user_id FROM orders EXCEPT SELECT user_id FROM orders']:
            expected=[[str(v) for v in row] for row in db.execute(sql).fetchall()]
            assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected)),sql
        assert Counter(map(tuple,query('SELECT * FROM (SELECT row_number() OVER () AS n FROM orders) s')))==Counter((str(i),) for i in range(1,1001))
        union_error=native_baseline('SELECT fraction AS x FROM business.money UNION ALL SELECT id FROM business.money')
        assert union_error['sqlstate']=='XX000' and union_error['message']=='Could not cast value',union_error
        sql='SELECT user_id FROM orders UNION ALL SELECT 1'
        assert Counter(map(tuple,query(sql)))==Counter([(str(i),) for i in range(1000)]+[('1',)]),sql
        q71_path=ROOT/'scripts/tpcds/queries/q71.sql';assert hashlib.sha256(q71_path.read_bytes()).hexdigest()==pin['query_sha256']['q71.sql']
        q71=q71_path.read_text();expected_q71=[[str(v) for v in row] for row in db.execute(q71).fetchall()]
        assert expected_q71==[['51','union_brand','8','15','42.25']],expected_q71
        assert query(q71)==expected_q71
        (root/'q71-acceptance.json').write_text(json.dumps({'sql_sha256':pin['query_sha256']['q71.sql'],'rows':expected_q71,'source_types':'original pinned schemas','workers':2,'partitions':3,'union_queries':union_queries},indent=2)+'\n')
        assert query('WITH s AS (SELECT user_id FROM orders WHERE user_id<3) SELECT a.user_id FROM s a JOIN s b ON a.user_id=b.user_id ORDER BY a.user_id')==[['0'],['1'],['2']]
        assert query('WITH s AS MATERIALIZED (SELECT user_id FROM orders WHERE user_id<3) SELECT a.user_id FROM s a JOIN s b ON a.user_id=b.user_id ORDER BY a.user_id')==[['0'],['1'],['2']]
        for sql in [
            'WITH RECURSIVE s AS (SELECT user_id FROM orders UNION ALL SELECT user_id FROM s) SELECT * FROM s',
            'SELECT * FROM orders a JOIN LATERAL (SELECT user_id FROM orders b WHERE b.user_id=a.user_id LIMIT 1) s ON true',
            'SELECT * FROM (SELECT user_id FROM orders WHERE false AND random()>0) s',
        ]:
            _,errors,_,_=client.query(sql)
            assert errors and errors[0]['C']=='0A000',(sql,errors)
        assert query("SELECT SUBSTRING(label,CAST(NULL AS INTEGER),2) AS missing_start,SUBSTRING(label,1,CAST(NULL AS INTEGER)) AS missing_length FROM business.items WHERE id=1")==[[None,None]]
        assert query("SELECT SUBSTRING(label,1,-1) FROM business.items WHERE id=0")==[[None]]
        native_oracle("SELECT SUBSTRING(label,0,2) AS zero_start,SUBSTRING(label,-1,3) AS negative_start,SUBSTRING(label,-1) AS suffix FROM business.items WHERE id=1")
        native_oracle("SELECT SUBSTRING(label,1,-1) FROM business.items WHERE id=1")
        query("PREPARE scalar_membership(bigint,text) AS SELECT user_id,user_id IN (1,$1,NULL) AS member,CONCAT($2,NULL) AS joined FROM orders WHERE user_id<3 ORDER BY user_id")
        assert query("EXECUTE scalar_membership(2,'x')")==[['0',None,'x'],['1','t','x'],['2','t','x']]
        assert query("EXECUTE scalar_membership(NULL,NULL)")==[['0',None,''],['1','t',''],['2',None,'']]
        query('DEALLOCATE scalar_membership')
        query('PREPARE operator_limit(bigint) AS SELECT user_id FROM orders WHERE user_id>995 ORDER BY user_id DESC LIMIT $1 OFFSET 1')
        assert query('EXECUTE operator_limit(2)')==[['998'],['997']]
        assert query('EXECUTE operator_limit(0)')==[]
        assert query('EXECUTE operator_limit(NULL)')==[['998'],['997'],['996']]
        failed('EXECUTE operator_limit(-1)','2201W')
        query('DEALLOCATE operator_limit')
        query('PREPARE derived_limit(bigint,bigint) AS WITH s AS (SELECT user_id,amount/3 AS x FROM orders WHERE user_id<$1 ORDER BY user_id DESC LIMIT $2 OFFSET 1) SELECT user_id,x FROM s ORDER BY user_id')
        assert query('EXECUTE derived_limit(4,2)')==[['1',str(1/3)],['2',str(2/3)]]
        assert query('EXECUTE derived_limit(4,0)')==[]
        assert query('EXECUTE derived_limit(NULL,2)')==[]
        query('DEALLOCATE derived_limit')
        # PG can satisfy ordering through sorted aggregation or MergeJoin.
        # C++ retains its own algorithms and must sort before the inner LIMIT.
        query('SET enable_hashagg=off; SET enable_hashjoin=off; SET enable_nestloop=off')
        for sql in [
            'SELECT s.user_id,s.n FROM (SELECT user_id,COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY user_id LIMIT 5 OFFSET 2) s ORDER BY user_id DESC',
            'SELECT s.user_id FROM (SELECT a.user_id FROM orders a JOIN orders b ON a.user_id=b.user_id WHERE a.user_id<8 ORDER BY a.user_id LIMIT 3 OFFSET 1) s ORDER BY user_id DESC',
        ]:
            expected=[[str(v) for v in row] for row in db.execute(sql).fetchall()]
            assert query(sql)==expected,sql
        query('RESET enable_hashagg; RESET enable_hashjoin; RESET enable_nestloop')
        # Hold an ordinary PG Portal while checking the live AQE diagnostics
        # and final selected-task statistics, before cursor cleanup removes the job.
        def check_main_path_aqe(aqe_sql,label,join=False):
            aqe_expected=[[None if v is None else str(v) for v in row] for row in db.execute(aqe_sql).fetchall()]
            before_plans=set((root/'master').glob('session-*/**/execution.plan'))
            parse=b'aqe_stmt\0'+aqe_sql.encode()+b'\0'+struct.pack('!H',0)
            bind=b'aqe_portal\0aqe_stmt\0'+struct.pack('!HHH',0,0,0)
            execute_aqe=lambda n:packet(b'E',b'aqe_portal\0'+struct.pack('!I',n))
            client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+execute_aqe(1)+packet(b'H'))
            aqe_first,errors,_,kind=client.read_until(b's')
            assert not errors and kind==b's' and len(aqe_first)==1,(errors,kind)
            active_plans=set((root/'master').glob('session-*/**/execution.plan'))-before_plans
            assert len(active_plans)==1,active_plans
            job=next(iter(active_plans)).parent
            assert not (job/'result-coalescing.plan').exists()
            assert not (job/'adaptive-revisions').exists()
            assert not any(p.suffix in ('.reservation','.remote','.selected') for p in (job/'tasks').glob('*'))
            assert not (job/'result-coalescing.plan').exists() and not (job/'adaptive-revisions').exists(),list(job.iterdir())
            original=(job/'execution.plan').read_bytes()
            original_hash=hashlib.sha256(original).hexdigest()
            diagnostic=json.loads((job/'aqe-diagnostics.json').read_text())
            assert diagnostic['advisory'] and diagnostic['version']==1 and diagnostic['omitted']==0,diagnostic
            events=diagnostic['events'];rule='coalesce'
            if not join:
                assert not any(e['phase']=='activation' or (e['phase']=='candidate' and e['outcome']=='selected') for e in events),diagnostic
                assert any(e['phase']=='eligibility' and e['outcome']=='unsupported-shape' for e in events),diagnostic
                evidence=root/label;shutil.copytree(job,evidence)
                client.socket.sendall(execute_aqe(0)+packet(b'H'))
                rest,errors,_,kind=client.read_until(b's');assert not errors and kind==b'C',(errors,kind)
                assert Counter(map(tuple,aqe_first+rest))==Counter(map(tuple,aqe_expected))
                client.socket.sendall(packet(b'C',b'Saqe_stmt\0')+packet(b'S'));client.read_until(b'Z')
                (root/(label+'-acceptance.json')).write_text(json.dumps({'sql':aqe_sql,'rows':len(aqe_first+rest),'eligibility':'native terminal INNER Join only; aggregate unchanged','diagnostics':diagnostic},indent=2)+'\n')
                return
            activated=[i for i,e in enumerate(events) if e['phase']=='activation' and e['outcome']=='completed']
            assert activated and any(e['phase']=='candidate' and e['rule']==rule and e['outcome']=='selected' for e in events),diagnostic
            assert not any(e['phase'] in ('publication','writer-install') for e in events),diagnostic
            snapshots=[]
            for index in activated:
                event=events[index];scope=lambda e:e['stage']==event['stage'] and e['revision']==event['revision']
                selected=[e for e in events[:index] if scope(e) and e['phase']=='candidate' and e['rule']==rule and e['outcome']=='selected']
                inputs=[e for e in events[:index] if scope(e) and e['phase']=='input-snapshot' and e['outcome']=='observed']
                assert selected and len(inputs)==(2 if join else 1) and all(e['source_stage'] is not None and e['generation']>0 and e['blocks']>0 for e in inputs),diagnostic
                previous=-1
                for phase in ('proof-validation','output-install','stage-install','coordinator-install'):
                    completed=[i for i,e in enumerate(events[:index]) if scope(e) and e['phase']==phase and e['outcome']=='completed']
                    assert len(completed)==1 and previous<completed[0],(phase,diagnostic)
                    previous=completed[0]
                snapshots.extend(inputs)
            evidence=root/label;shutil.copytree(job,evidence)
            original_text=(evidence/'execution.plan').read_text()
            diagnostic=json.loads((evidence/'aqe-diagnostics.json').read_text())
            assert diagnostic['advisory'] and diagnostic['version']==1 and diagnostic['omitted']==0,diagnostic
            events=diagnostic['events'];rule='coalesce'
            choices=[e for e in events if e['phase']=='candidate' and e['outcome']=='selected' and e['rule']==rule]
            assert choices,diagnostic
            original_tasks={};stage=None
            # Parse only top-level plan records; quoted LocalPlans contain SQL.
            for line in original_text.splitlines():
                if line.startswith('stage '):stage=int(line.split()[1])
                elif line.startswith('tasks '):original_tasks[stage]=int(line.split()[1])
            effective_tasks={};effective_selected={};stage=None
            for line in (evidence/'stage-statistics.txt').read_text().splitlines():
                if line.startswith('stage '):
                    stage=int(line.split()[1]);effective_tasks[stage]=0;effective_selected[stage]=[]
                elif line.startswith('selected '):
                    effective_tasks[stage]+=1;effective_selected[stage].append(tuple(map(int,line.split()[1:])))
            for choice in choices:
                consumer=choice['stage'];revision=choice['revision']
                choice_activated=[i for i,e in enumerate(events) if e['stage']==consumer and e['revision']==revision and e['phase']=='activation' and e['outcome']=='completed']
                assert len(choice_activated)==1,diagnostic
                before=events[:choice_activated[0]]
                for phase in ('proof-validation','output-install','stage-install','coordinator-install'):
                    assert any(e['stage']==consumer and e['revision']==revision and e['phase']==phase and e['outcome']=='completed' for e in before),(phase,diagnostic)
                choice_snapshots=[e for e in before if e['stage']==consumer and e['revision']==revision and e['phase']=='input-snapshot']
                assert len(choice_snapshots)==(2 if join else 1),choice_snapshots
                for snapshot in choice_snapshots:
                    producer=snapshot['source_stage']
                    assert snapshot['generation']>0 and snapshot['blocks']>0,snapshot
                    assert effective_tasks[producer]==original_tasks[producer],(original_tasks,effective_tasks)
                assert effective_tasks[consumer]<original_tasks[consumer],(original_tasks,effective_tasks)

            proof_hashes={name:hashlib.sha256((evidence/name).read_bytes()).hexdigest()
                          for name in ('execution.plan','aqe-diagnostics.json')}
            client.socket.sendall(execute_aqe(0)+packet(b'H'))
            aqe_rest,errors,_,kind=client.read_until(b's')
            assert not errors and kind==b'C',(errors,kind)
            assert Counter(map(tuple,aqe_first+aqe_rest))==Counter(map(tuple,aqe_expected))
            client.socket.sendall(packet(b'C',b'Saqe_stmt\0')+packet(b'S'));client.read_until(b'Z')
            deadline=time.monotonic()+6
            while 'CSPARK_QUERIES 1 0' not in rpc(endpoint,6,'CSPARK_CLUSTER 1 diagnostics'):
                assert time.monotonic()<deadline;time.sleep(.02)
            # This entry validates live Portal ownership and advisory AQE
            # observation. Disk attempt selection/replay is retired; live
            # coordinator fixtures own retry/output fencing coverage.
            replay=root/(label+'-unsupported-resume');shutil.copytree(evidence,replay)
            resumed=subprocess.run(list(map(str,[binary,'resume-query',replay,'unsupported-retired-resume',worker_endpoint,peer_endpoint])),
                                   capture_output=True,text=True,timeout=30)
            assert resumed.returncode==2 and 'Usage:' in resumed.stderr and 'resume-query' not in resumed.stderr,resumed
            assert all(hashlib.sha256((replay/name).read_bytes()).hexdigest()==digest for name,digest in proof_hashes.items())
            (root/(label+'.json')).write_text(json.dumps({
                'sql':aqe_sql,'rows':len(aqe_expected),'partitions':3,'original_sha256':original_hash,
                'selected':effective_selected,'original_tasks':original_tasks,'effective_tasks':effective_tasks,
                'advisory_sha256':proof_hashes,'workers':[worker_endpoint,peer_endpoint],'evidence':str(evidence),
                'activation': [events[i] for i in activated], 'input_snapshots':snapshots,
                'unsupported_resume':str(replay),
                'verification_scope':'live Portal rows, candidate/input/proof/install/activation diagnostics; no disk attempt replay authority'},indent=2)+'\n')
        check_main_path_aqe('SELECT user_id,COUNT(*) AS n FROM orders WHERE user_id<23 GROUP BY user_id','main-path-aqe')
        check_main_path_aqe('SELECT a.user_id,a.amount FROM orders a JOIN orders b ON a.user_id=b.user_id WHERE a.user_id<23','main-path-aqe-join',True)
        counters={ep:json.loads(run([binary,'worker-stats',ep])) for ep in [worker_endpoint,peer_endpoint]}
        assert all(c['completed_attempts']>0 and c['exchange_bytes']>0 for c in counters.values()),counters
        (root/'operator-acceptance.json').write_text(json.dumps({'q96_sha256':pin['query_sha256']['q96.sql'],'q96_nonempty_rows':expected_q96,'partitions':3,'workers':counters,'ordered_queries':operator_queries},indent=2)+'\n')
        query('RESET search_path; RESET cspark.partitions')
        member=next(shlex.split(line) for line in run([binary,'cluster-members',endpoint]).splitlines()[1:]
                    if shlex.split(line)[3]==peer_endpoint)
        run([binary,'cluster-drain',endpoint,member[0]])
        peer_process.terminate();peer_process.wait(timeout=5)
        def diagnostics():return rpc(endpoint,6,'CSPARK_CLUSTER 1 diagnostics')
        def empty_registry(timeout=6):
            deadline=time.monotonic()+timeout
            while 'CSPARK_QUERIES 1 0' not in diagnostics():
                assert time.monotonic()<deadline,diagnostics();time.sleep(.02)
        def describe_types(data):
            count=struct.unpack_from('!H',data)[0];offset=2;types=[]
            for _ in range(count):
                offset=data.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',data,offset+6)[0]);offset+=18
            return types
        def engine_stats():
            return {key:int(value) for key,value in (item.split('=') for item in query('SELECT pg_catalog.cspark_execution_stats()')[0][0].split())}
        assert engine_stats()['backend_pid']==client.key[0]
        # Statement and Portal descriptions must expose the same converted
        # OID and decimal typmod, before either path schedules a Task.
        def description_fields(data):
            count=struct.unpack_from('!H',data)[0];offset=2;fields=[]
            for _ in range(count):
                end=data.index(b'\0',offset);name=data[offset:end].decode();offset=end+1
                fields.append((name,struct.unpack_from('!I',data,offset+6)[0],struct.unpack_from('!i',data,offset+12)[0]));offset+=18
            return fields
        schemas=[
            ('SELECT COUNT(DISTINCT price) AS n,STDDEV_SAMP(price) AS sd FROM business.money',[20,701]),
            ('SELECT STDDEV_SAMP(amount) AS sd,COUNT(DISTINCT amount) AS n FROM business.orders',[701,20]),
            ('SELECT ROUND(price) AS whole,ROUND(price,1) AS tenth FROM business.money',[1700,1700]),
            ('SELECT ROUND(price/3,1) AS value FROM business.money',[701]),
            ('SELECT LOWER(label) AS value FROM business.items',[25]),
            ('SELECT DISTINCT ROUND(price/3,1) AS value FROM business.money',[701]),
            ('SELECT id AS value FROM business.items UNION SELECT user_id FROM business.orders',[20]),
            ('SELECT s.mean FROM (SELECT AVG(price) AS mean FROM business.money) s',[701]),
            ('WITH s AS (SELECT amount/3 AS x FROM business.orders) SELECT SUM(x) AS total FROM s',[701]),
            ('SELECT s.product FROM (SELECT price*1.5 AS product FROM business.money) s',[1700]),
            ("SELECT label IN ('你好',NULL) AS member,NOT active AS negated,SUBSTRING(label,1,1) AS part,CONCAT(label,'x') AS joined,label LIKE '你%' AS matched FROM business.items",[16,16,25,25,16]),
            ('SELECT 1.2*2.4 AS constant FROM business.orders WHERE user_id=1',[1700]),
            ('SELECT CAST(1.2 AS NUMERIC(10,3)) AS constant FROM business.orders WHERE user_id=1',[1700]),
            ('SELECT AVG(amount) AS mean,amount/3 AS quotient FROM business.orders GROUP BY amount', [701,701]),
            ('SELECT price AS original,SUM(price) AS total FROM business.money GROUP BY price', [1700,1700]),
            ('SELECT CASE WHEN amount IS NULL THEN NULL ELSE amount/2 END AS value FROM business.orders',[701]),
            ('SELECT CAST(price AS NUMERIC(20,3)) AS widened FROM business.money',[1700]),
            ('SELECT CASE WHEN COUNT(*)>0 THEN COUNT(*) ELSE 0 END AS n FROM business.orders',[20]),
            ('SELECT CASE WHEN amount IS NULL THEN CAST(NULL AS DOUBLE PRECISION) ELSE amount END AS n FROM business.orders',[701])]
        schema_evidence=[]
        for i,(sql,oids) in enumerate(schemas):
            statement=('schema'+str(i)).encode();portal=('schema_portal'+str(i)).encode()
            initial=engine_stats()
            client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);statement_fields=description_fields(desc)
            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);portal_fields=description_fields(desc)
            assert statement_fields==portal_fields and [f[1] for f in portal_fields]==oids,(sql,statement_fields,portal_fields)
            if sql=='SELECT ROUND(price) AS whole,ROUND(price,1) AS tenth FROM business.money':
                assert portal_fields==[('whole',1700,(18<<16)+4),('tenth',1700,((18<<16)|1)+4)],portal_fields
            if sql=='SELECT s.product FROM (SELECT price*1.5 AS product FROM business.money) s':
                assert portal_fields==[('product',1700,((18<<16)|3)+4)],portal_fields
            assert engine_stats()['portal_runs']==initial['portal_runs'];empty_registry()
            schema_evidence.append({'sql':sql,'fields':portal_fields})
            client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
        (root/'converter-schema.json').write_text(json.dumps(schema_evidence,indent=2)+'\n')
        # Bind and Describe must prepare the external Portal without scheduling.
        query('BEGIN READ ONLY');initial=engine_stats();empty_registry()
        parse=b'never_run\0SELECT user_id FROM business.orders\0'+struct.pack('!H',0)
        bind=b'never_portal\0never_run\0'+struct.pack('!HHH',0,0,0)
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pnever_portal\0')+packet(b'S'))
        _,errors,_,_=client.read_until(b'Z');assert not errors,errors
        bound=engine_stats();assert bound['portal_starts']==initial['portal_starts']+1 and bound['portal_runs']==initial['portal_runs']
        empty_registry()
        client.socket.sendall(packet(b'C',b'Pnever_portal\0')+packet(b'S'));client.read_until(b'Z')
        assert engine_stats()['cleaned']==bound['cleaned']+1
        query('COMMIT')
        # A separately loaded test probe verifies copyObject and node text
        # roundtrips, then deliberately attempts forbidden Executor dispatch.
        probe_dir=root/'portal-probe';probe_dir.mkdir()
        shutil.copy2(ROOT/'tests/frontend/pg_portal_probe.c',probe_dir/'cspark_portal_probe.c')
        (probe_dir/'Makefile').write_text('MODULES = cspark_portal_probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
        run(['make','-C',probe_dir,'PG_CONFIG='+str(install/'bin/pg_config')])
        query('CREATE FUNCTION pg_catalog.cspark_portal_probe(text,boolean) RETURNS boolean AS '+literal(probe_dir/'cspark_portal_probe')+",'cspark_portal_probe' LANGUAGE C STRICT")
        assert query("SELECT pg_catalog.cspark_portal_probe('SELECT SUM(amount) AS total FROM business.orders',false)")==[['t']]
        probe=Client(sockets/'.s.PGSQL.55439');clients.append(probe)
        _,errors,_,_=probe.query("SELECT pg_catalog.cspark_portal_probe('SELECT COUNT(*) FROM business.orders',true)")
        assert errors and errors[0]['C']=='0A000' and 'cannot enter PG Executor' in errors[0]['M'],errors
        rows,errors,_,_=probe.query('SELECT pg_catalog.cspark_execution_stats()')
        assert not errors and 'executor_entries=1' in rows[0][0]
        probe.close();clients.remove(probe)
        query('CREATE FUNCTION pg_catalog.cspark_parameter_probe(integer) RETURNS boolean AS '+literal(probe_dir/'cspark_portal_probe')+",'cspark_parameter_probe' LANGUAGE C STRICT")
        for mode,state in ((0,'0A000'),(1,'42P02'),(2,'42804')):
            failed('SELECT pg_catalog.cspark_parameter_probe('+str(mode)+')',state)
            assert query('SELECT 1')==[['1']]
        query('DROP FUNCTION pg_catalog.cspark_parameter_probe(integer)')
        query('DROP FUNCTION pg_catalog.cspark_portal_probe(text,boolean)')
        assert query('SELECT SUM(amount) AS total FROM business.orders')==[[str(db.execute('SELECT SUM(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]]
        assert query('BEGIN READ ONLY; SELECT COUNT(*) FROM business.orders; SELECT COUNT(*) FROM business.orders; COMMIT')==[['1000'],['1000']]
        assert len(query('SELECT user_id,amount FROM business.orders'))==1000
        assert query('SELECT COUNT(*) AS n FROM business.orders')==[['1000']]
        assert query('SELECT user_id, SUM(amount) AS total FROM business.orders GROUP BY user_id HAVING COUNT(*)>0')
        assert len(query('SELECT l.user_id AS a,r.user_id AS b FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'))==1000
        assert query("SELECT pg_catalog.cspark_compile('SELECT SUM(amount) AS total FROM business.orders')")[0][0].startswith('CSPARK_NATIVE_QUERY ')
        assert query('EXPLAIN SELECT SUM(amount) AS total FROM business.orders')
        assert run([install/'bin/psql','-XAt','-h',sockets,'-p','55439','-d','postgres','-c','SELECT COUNT(*) FROM business.orders']).strip()=='1000'
        libraries=list((install/'lib').glob('libpq.dylib'))+list((install/'lib').glob('libpq.so'))
        pq=ctypes.CDLL(str(libraries[0]));pq.PQconnectdb.argtypes=[ctypes.c_char_p];pq.PQconnectdb.restype=ctypes.c_void_p
        pq.PQstatus.argtypes=[ctypes.c_void_p];pq.PQstatus.restype=ctypes.c_int
        pq.PQexec.argtypes=[ctypes.c_void_p,ctypes.c_char_p];pq.PQexec.restype=ctypes.c_void_p
        pq.PQresultStatus.argtypes=[ctypes.c_void_p];pq.PQresultStatus.restype=ctypes.c_int
        pq.PQgetvalue.argtypes=[ctypes.c_void_p,ctypes.c_int,ctypes.c_int];pq.PQgetvalue.restype=ctypes.c_char_p
        pq.PQclear.argtypes=[ctypes.c_void_p];pq.PQfinish.argtypes=[ctypes.c_void_p]
        connection=pq.PQconnectdb(('host='+str(sockets)+' port=55439 dbname=postgres user='+getpass.getuser()).encode())
        assert pq.PQstatus(connection)==0
        try:
            result=pq.PQexec(connection,b'SELECT COUNT(*) FROM business.orders')
            try:assert pq.PQresultStatus(result)==2 and pq.PQgetvalue(result,0,0)==b'1000'
            finally:pq.PQclear(result)
            pq.PQexecParams.argtypes=[ctypes.c_void_p,ctypes.c_char_p,ctypes.c_int,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_int]
            pq.PQexecParams.restype=ctypes.c_void_p
            result=pq.PQexecParams(connection,b'SELECT user_id,amount FROM business.orders WHERE user_id=3',0,None,None,None,None,1)
            try:
                assert pq.PQresultStatus(result)==2
                pq.PQgetvalue.restype=ctypes.c_void_p
                assert struct.unpack('!q',ctypes.string_at(pq.PQgetvalue(result,0,0),8))[0]==3
                assert struct.unpack('!q',ctypes.string_at(pq.PQgetvalue(result,0,1),8))[0]==3
            finally:
                pq.PQgetvalue.restype=ctypes.c_char_p;pq.PQclear(result)
            result=pq.PQexecParams(connection,b'SELECT AVG(amount) AS mean FROM business.orders WHERE user_id<4',0,None,None,None,None,1)
            try:
                assert pq.PQresultStatus(result)==2
                pq.PQftype.argtypes=[ctypes.c_void_p,ctypes.c_int];pq.PQftype.restype=ctypes.c_uint
                assert pq.PQftype(result,0)==701
                pq.PQgetvalue.restype=ctypes.c_void_p
                assert struct.unpack('!d',ctypes.string_at(pq.PQgetvalue(result,0,0),8))[0]==2.0
            finally:
                pq.PQgetvalue.restype=ctypes.c_char_p;pq.PQclear(result)
        finally:pq.PQfinish(connection)
        # Native errors and the read-only business transaction boundary.
        failed('SELECT missing FROM business.orders','42703')
        assert query('SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 3')==[['999'],['998'],['997']]
        failed('INSERT INTO business.orders VALUES (1,2)','0A000')
        # Utility wrappers cannot redirect remote business rows into PG data.
        failed('CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        failed('SELECT user_id INTO public.forbidden FROM business.orders','0A000')
        failed('EXPLAIN CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        failed('EXPLAIN ANALYZE CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        failed('CREATE MATERIALIZED VIEW public.forbidden_view AS SELECT user_id FROM business.orders','0A000')
        failed('CREATE TEMP TABLE local_data(n bigint)','0A000')
        failed('DO $$ BEGIN PERFORM count(*) FROM business.orders; END $$','0A000')
        assert query("SELECT to_regclass('public.forbidden') IS NULL")==[['t']]
        assert query("SELECT to_regclass('public.forbidden_view') IS NULL")==[['t']]
        query("CREATE FUNCTION public.local_function() RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT 1'")
        assert query('SELECT public.local_function()')==[['1']]
        query('DROP FUNCTION public.local_function()')
        query("CREATE FUNCTION public.local_function() RETURNS integer LANGUAGE SQL IMMUTABLE SECURITY DEFINER AS 'SELECT 1'")
        failed('SELECT public.local_function()','0A000');query('DROP FUNCTION public.local_function()')
        query('CREATE VIEW public.local_view AS SELECT 1 AS n')
        failed('SELECT n FROM (SELECT n FROM public.local_view) nested','0A000');query('DROP VIEW public.local_view')
        empty_registry()
        query('BEGIN');failed('SELECT user_id FROM business.orders','25006');query('ROLLBACK')
        query('BEGIN READ ONLY');assert query('SELECT COUNT(*) FROM business.orders')==[['1000']];query('COMMIT')
        query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');failed('SELECT COUNT(*) FROM business.orders','0A000');query('ROLLBACK')
        from test_pg_parameters import check_parameters
        parameter_path=check_parameters(client,query,failed,engine_stats,empty_registry,native=True)
        (root/'parameter-path.json').write_text(json.dumps(parameter_path,indent=2)+'\n')
        query('PREPARE cached AS SELECT SUM(amount) AS total FROM business.orders');first=query('EXECUTE cached');assert query('EXECUTE cached')==first
        query('BEGIN');failed('EXECUTE cached','25006');query('ROLLBACK');assert query('EXECUTE cached')==first;query('DEALLOCATE cached')
        # Simple rows preserve all admitted scalar types through PG conversion.
        actual=query('SELECT id,amount,label,active,day FROM business.items')
        def pg_value(v):return None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v)
        expected=[[pg_value(v) for v in row] for row in db.execute('SELECT * FROM read_parquet('+literal(typed)+')').fetchall()]
        assert Counter(map(tuple,actual))==Counter(map(tuple,expected))
        assert query('SELECT MIN(label) AS first,MAX(day) AS last,COUNT(active) AS n FROM business.items')==[['你好','2026-10-23','19']]
        query("SET DateStyle='SQL, DMY'")
        assert query("SELECT COUNT(*) AS n FROM business.items WHERE day=DATE '23/10/2026'")==[['23']]
        query("SET DateStyle='ISO, MDY'")
        # Parse/Describe must advertise the adopted NUMERIC before first Execute.
        parse=b'sum_integer\0SELECT SUM(id) AS total FROM business.items\0'+struct.pack('!H',0)
        client.socket.sendall(packet(b'P',parse)+packet(b'D',b'Ssum_integer\0')+packet(b'H'))
        _,errors,desc,_=client.read_until(b'T');assert not errors and describe_types(desc)==[1700]
        bind=b'integer_portal\0sum_integer\0'+struct.pack('!HHH',0,0,0)
        client.socket.sendall(packet(b'B',bind)+packet(b'E',b'integer_portal\0'+struct.pack('!I',0))+packet(b'H'))
        rows,errors,_,kind=client.read_until(b's');assert not errors and rows==[['253']] and kind==b'C'
        client.socket.sendall(packet(b'S'));client.read_until(b'Z')
        # One Portal pulls bounded source batches once, across Execute suspension.
        query('SET cspark.batch_rows=4; SET cspark.batch_bytes=2048')
        parse=b'rows_plan\0SELECT id,amount,label,active,day FROM business.items\0'+struct.pack('!H',0)
        bind=b'rows_portal\0rows_plan\0'+struct.pack('!HHH',0,0,0)
        execute=lambda n:packet(b'E',b'rows_portal\0'+struct.pack('!I',n))
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Prows_portal\0')+execute(2)+packet(b'H'))
        first,errors,desc,kind=client.read_until(b's');assert not errors and kind==b's' and len(first)==2 and describe_types(desc)==[23,20,25,16,1082]
        time.sleep(3);assert 'CSPARK_QUERIES 1 1' in diagnostics(),diagnostics()
        client.socket.sendall(execute(3)+packet(b'H'));second,errors,_,kind=client.read_until(b's');assert not errors and len(second)==3 and kind==b's'
        client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,kind=client.read_until(b's');assert not errors and kind==b'C'
        assert Counter(map(tuple,first+second+rest))==Counter(map(tuple,expected))
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');empty_registry()
        # PG authentication and table privileges stay native. Failed privilege
        # checks must happen before remote context resolution or submission.
        query("CREATE ROLE cspark_reader LOGIN PASSWORD 'reader-fixture-password'; GRANT USAGE ON SCHEMA business TO cspark_reader")
        hba=frontend/'data/pg_hba.conf';hba.write_text('local all cspark_reader scram-sha-256\n'+hba.read_text());query('SELECT pg_reload_conf()')
        pq.PQresultErrorField.argtypes=[ctypes.c_void_p,ctypes.c_int];pq.PQresultErrorField.restype=ctypes.c_char_p
        pq.PQerrorMessage.argtypes=[ctypes.c_void_p];pq.PQerrorMessage.restype=ctypes.c_char_p
        role_dsn='host='+str(sockets)+' port=55439 dbname=postgres user=cspark_reader password='
        reader=pq.PQconnectdb((role_dsn+'wrong').encode());assert pq.PQstatus(reader)!=0;pq.PQfinish(reader)
        reader=pq.PQconnectdb((role_dsn+'reader-fixture-password').encode());assert pq.PQstatus(reader)==0,pq.PQerrorMessage(reader)
        try:
            for sql in [b'SELECT COUNT(*) FROM business.orders',
                        b'SELECT COUNT(*) FROM (SELECT user_id FROM business.orders) s',
                        b'WITH s AS (SELECT user_id FROM business.orders) SELECT COUNT(*) FROM s']:
                result=pq.PQexec(reader,sql)
                try:assert pq.PQresultStatus(result)==7 and pq.PQresultErrorField(result,ord('C'))==b'42501'
                finally:pq.PQclear(result)
            query('GRANT SELECT ON business.orders TO cspark_reader')
            result=pq.PQexec(reader,b'SELECT COUNT(*) FROM business.orders')
            try:assert pq.PQresultStatus(result)==2 and pq.PQgetvalue(result,0,0)==b'1000'
            finally:pq.PQclear(result)
        finally:pq.PQfinish(reader)
        empty_registry()
        session_root=next((root/'master').glob('session-*'));before_dispatch=(session_root/'scheduling.log').read_bytes();before_ids=set((session_root/'.released-ids').iterdir())
        explain=query('EXPLAIN SELECT SUM(amount) AS total FROM business.orders');assert any('Cspark Portal' in row[0] for row in explain)
        empty_registry();assert (session_root/'scheduling.log').read_bytes()==before_dispatch and set((session_root/'.released-ids').iterdir())==before_ids
        analyzed=query('EXPLAIN ANALYZE SELECT COUNT(*) FROM business.orders')
        assert any('Cspark Portal' in row[0] for row in analyzed) and any('Actual Rows' in row[0] for row in analyzed)
        query('BEGIN READ ONLY; DECLARE forward_cursor NO SCROLL CURSOR FOR SELECT id FROM business.items')
        assert len(query('FETCH FORWARD 2 FROM forward_cursor'))==2
        assert len(query('FETCH FORWARD ALL FROM forward_cursor'))==21
        query('SAVEPOINT negative_fetch');failed('FETCH FORWARD -1 FROM forward_cursor','0A000');query('ROLLBACK TO SAVEPOINT negative_fetch')
        query('CLOSE forward_cursor; COMMIT');empty_registry()
        path=engine_stats();assert path['portal_starts']>0 and path['portal_runs']>0
        assert path['executor_entries']==0 and path['custom_scan_plans']==0,path
        (root/'execution-path.json').write_text(json.dumps(path,indent=2)+'\n')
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
        assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
        cancel_path=engine_stats();assert cancel_path['executor_entries']==0 and cancel_path['custom_scan_plans']==0,cancel_path
        (root/'parameter-cancel-path.json').write_text(json.dumps(cancel_path,indent=2)+'\n')
        # An actual killed Worker is replaced while the same native PG query waits.
        os.kill(worker_process.pid,signal.SIGSTOP)
        client.socket.sendall(packet(b'Q',b'SELECT COUNT(*) AS n,AVG(amount) AS mean FROM business.orders\0'))
        deadline=time.monotonic()+3
        while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
        worker_process.kill();worker_process.wait(timeout=3)
        start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker-replacement'],'worker');worker_process=children[-1]
        rows,errors,_,_=client.read_until(b'Z');expected_mean=db.execute('SELECT AVG(amount) FROM orders').fetchone()[0]
        assert not errors and rows[0][0]=='1000' and math.isclose(float(rows[0][1]),expected_mean,rel_tol=1e-12),(rows,errors);empty_registry()
        # Disconnect and SIGKILL cover both proactive cleanup and lease fallback.
        def suspended():
            c=Client(sockets/'.s.PGSQL.55439');clients.append(c)
            assert not c.query('SET cspark.batch_rows=4')[1]
            parse=b'held\0SELECT id FROM business.items\0'+struct.pack('!H',0);bind=b'held_portal\0held\0'+struct.pack('!HHH',0,0,0)
            c.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'E',b'held_portal\0'+struct.pack('!I',2))+packet(b'H'))
            rows,errors,_,kind=c.read_until(b's');assert len(rows)==2 and not errors and kind==b's';assert 'CSPARK_QUERIES 1 1' in diagnostics();return c
        disconnected=suspended();disconnected.close();empty_registry(timeout=2)
        killed=suspended();os.kill(killed.key[0],signal.SIGKILL);killed.socket.close();empty_registry(timeout=6)
        deadline=time.monotonic()+10
        while True:
            try:replacement=Client(sockets/'.s.PGSQL.55439');break
            except (OSError,RuntimeError):assert time.monotonic()<deadline;time.sleep(.05)
        client=replacement;clients.append(client);assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
        # Losing master reports a bounded native connection error; local PG
        # metadata/session queries remain usable after that statement fails.
        held=suspended()
        from test_pg_aqe_recovery import check_aqe_crash
        check_aqe_crash(binary,root,endpoint,master_process,client,db,run)
        held.socket.sendall(packet(b'E',b'held_portal\0'+struct.pack('!I',0))+packet(b'H'))
        _,errors,_,kind=held.read_until(b's');assert errors and errors[0]['C']=='08006',errors
        held.socket.sendall(packet(b'S'));held.read_until(b'Z')
        assert query('SELECT 1')==[['1']]
        assert (frontend/'data/postmaster.pid').read_text().splitlines()[0]==postmaster
        (root/'result.json').write_text(json.dumps({'status':'passed','pg':'17.4','same_postmaster':True,'portal_engine':True,'pg_executor_bypassed':True,'no_custom_scan':True,'utility_and_recursive_local_side_effect_fences':True,'native_clients':['psql','libpq','raw protocol'],'scram_and_pg_permissions':True,'simple_and_parameterized_extended':True,'sql_prepare_parameters':True,'sum_integer_described_as_numeric':True,'datestyle_independent_date_constant':True,'cached_plan_and_portal_suspension':True,'native_cancel_timeout_subtransaction_cleanup':True,'worker_replacement':True,'disconnect_cleanup':True,'backend_sigkill_lease_cleanup':True,'master_loss_recovery_of_pg_session':True,'aqe_inflight_crash_query_restart_unsupported':True,'artifacts':str(root)},indent=2)+'\n')
        print('PASS resident PG Simple/Extended/Describe, typed rows, native SCRAM/permissions, cancellation/timeout/subtransaction cleanup, Worker replacement, disconnect, backend SIGKILL lease and master loss',root)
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
            cleanup_frontend(root, frontend, succeeded=body_ok)
            cleanup_ok=True
        finally:
            timing_finish(body_ok,cleanup_ok)
if __name__=='__main__':main()
