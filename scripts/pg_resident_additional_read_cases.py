"""Additional resident assertions used by isolated and shared fixture paths."""
from test_pg_custom_scan import Client,packet
from collections import Counter
from decimal import Decimal
import ctypes
import duckdb
from plan_description import input_summaries,stage_sections as explain_stage_sections,task_count as explain_task_count,task_counts as explain_task_counts,source_stages
import getpass
import hashlib
import json
import math
import os
from test_worker_resources import rpc
import signal
import shlex
import struct
import subprocess
import time

def run_aggregate_operand_quantified(*, args, check, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'equal_any', 'not_equal_any', 'less_any', 'greater_equal_all',
        'equal_all', 'not_equal_all', 'empty_count', 'empty_min',
        'empty_max', 'grouped_outer_operand', 'scalar_all_filter', 'count_and_max_over_values',
        'having_nonempty_table_source', 'having_nonempty_values_source', 'having_empty_table_source', 'having_empty_values_source',
        'having_count_gt_one_table_source', 'having_count_gt_one_values_source', 'rollup_having_operand', 'nonempty_input_duplicates_and_null',
        'nonempty_input_nonmatch_and_null', 'nonempty_input_nonmatch_only', 'nonempty_input_null_only', 'nonempty_input_empty_rhs',
        'empty_input_duplicates_and_null', 'empty_input_nonmatch_and_null', 'empty_input_nonmatch_only', 'empty_input_null_only',
        'empty_input_empty_rhs',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    # MARK preserves the one-row global aggregate probe. Compare
    # NULL, duplicates, empty candidates and empty aggregate input
    # against the independent PostgreSQL oracle.
    for input_id, predicate in (
        ('nonempty_input', 'id < 4'),
        ('empty_input', 'id < 0'),
    ):
        for case_id, candidates in (
            ('duplicates_and_null', 'SELECT n FROM (VALUES (4::bigint),(NULL::bigint),(4::bigint)) v(n)'),
            ('nonmatch_and_null', 'SELECT n FROM (VALUES (5::bigint),(NULL::bigint)) v(n)'),
            ('nonmatch_only', 'SELECT n FROM (VALUES (5::bigint)) v(n)'),
            ('null_only', 'SELECT n FROM (VALUES (NULL::bigint)) v(n)'),
            ('empty_rhs', 'SELECT n FROM (VALUES (4::bigint)) v(n) WHERE false'),
        ):
            if args.subcase not in (None, input_id + '_' + case_id):
                continue
            check('SELECT count(*) = ANY(' + candidates + '),count(*) < ALL(' + candidates +
                  ') FROM business.items WHERE ' + predicate)
    if args.case=='aggregate-operand-quantified':
        if args.subcase is not None and not evidence:
            raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
        (root/'aggregate-operand-quantified-acceptance.json').write_text(
            json.dumps({'queries':evidence},indent=2)+'\n')
        print('PASS aggregate operands with quantified subqueries',flush=True)
        return
    for case_id, operation in (
        ('equal_any', '=ANY'),
        ('not_equal_any', '<>ANY'),
        ('less_any', '<ANY'),
        ('greater_equal_all', '>=ALL'),
        ('equal_all', '=ALL'),
        ('not_equal_all', '<>ALL'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.id,a.id '+operation+'(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id')
    for case_id, aggregate in (
        ('empty_count', 'COUNT(*)'),
        ('empty_min', 'MIN(b.id)'),
        ('empty_max', 'MAX(b.id)'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.id,a.id=ANY(SELECT '+aggregate+' FROM business.items b WHERE b.active=a.active AND b.id<2),a.id<ALL(SELECT '+aggregate+' FROM business.items b WHERE b.active=a.active AND b.id<2) FROM business.items a ORDER BY a.id')
    if args.subcase in (None, 'grouped_outer_operand'):
        check('SELECT a.id,a.id IN(SELECT MAX(b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id')
    if args.subcase in (None, 'scalar_all_filter'):
        check('SELECT a.id FROM business.items a WHERE a.id<ALL(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active) ORDER BY a.id')
    if args.subcase in (None, 'count_and_max_over_values'):
        check('SELECT a.k,a.v=ANY(SELECT COUNT(*) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k),a.v<ALL(SELECT MAX(b.v) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k) FROM (VALUES (1,1),(2,2),(3,3),(3,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) a(k,v) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    for case_id, having in (
        ('having_nonempty', 'COUNT(*)>0'),
        ('having_empty', 'COUNT(*)=0'),
        ('having_count_gt_one', 'COUNT(*)>1'),
    ):
        if args.subcase in (None, case_id + '_table_source'):
            check('SELECT a.id,a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active HAVING '+having+'),a.id<ALL(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active HAVING '+having+') FROM business.items a ORDER BY a.id')
        if args.subcase in (None, case_id + '_values_source'):
            check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k HAVING '+having+'),a.v<ALL(SELECT MAX(b.v) FROM (VALUES (1,1),(1,1),(2,CAST(NULL AS INTEGER))) b(k,v) WHERE b.k=a.k HAVING '+having+') FROM (VALUES (1,1),(2,2),(3,3),(3,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) a(k,v) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'rollup_having_operand'):
        check('SELECT a.id,GROUPING(a.id),a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.id=a.id HAVING COUNT(*)>0),a.id>=ALL(SELECT MAX(b.id) FROM business.items b WHERE b.id=a.id HAVING COUNT(*)>0) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id')
    (root/'aggregate-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'ungrouped aggregate zero/one row; EXISTS presence distinguishes HAVING removal from NULL'},indent=2)+'\n')
    print('PASS aggregate quantified '+str(len(evidence))+' native results and retained PG checks including HAVING',flush=True);return

def run_boolean_exists(*, args, check, evidence, native_oracle, root):
    if args.subcase is not None and args.subcase not in (
        'two_correlated_alternatives', 'conjunction_with_alternatives', 'contradictory_branch', 'empty_branch',
        'null_and_duplicate_inputs', 'materialized_case', 'grouped_filter', 'local_or_alternatives',
        'boolean_product_limits', 'division_by_zero_branch',
    ):
        raise ValueError(f'unknown boolean-exists subcase: {args.subcase}')
    for case_id, sql in (
        ('two_correlated_alternatives', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OR b.amount>a.amount) FROM business.items a'),
        ('conjunction_with_alternatives', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND (b.id<a.id OR b.amount>a.amount)) AS matched FROM business.items a ORDER BY a.id'),
        ('contradictory_branch', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE (b.id<a.id AND b.id>=a.id) OR (b.id=a.id AND b.label=a.label)) AS matched FROM business.items a ORDER BY a.id'),
        ('empty_branch', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<0 OR b.id<a.id) AS matched FROM business.items a ORDER BY a.id'),
        ('null_and_duplicate_inputs', 'SELECT a.id,a.n,EXISTS(SELECT 1 FROM business.items b WHERE (b.id>=a.id AND b.id<a.n) OR b.amount=a.n) AS matched,NOT EXISTS(SELECT 1 FROM business.items b WHERE (b.id>=a.id AND b.id<a.n) OR b.amount=a.n) AS absent FROM (VALUES (0,1),(0,1),(NULL::integer,3),(2,NULL::integer),(NULL,NULL),(24,30)) a(id,n) ORDER BY a.id NULLS FIRST,a.n NULLS FIRST'),
        ('materialized_case', 'WITH s AS MATERIALIZED(SELECT id,active,label FROM business.items WHERE id<5) SELECT a.id,CASE WHEN a.id<5 THEN EXISTS(SELECT 1 FROM s b WHERE b.active=a.active AND (b.id<a.id OR b.label=a.label)) ELSE false END AS matched FROM business.items a ORDER BY a.id LIMIT 7'),
        ('grouped_filter', 'SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM business.items b WHERE (b.active=a.active AND b.id<a.id) OR b.label<a.label)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    pending=[]
    if args.subcase in (None, 'local_or_alternatives'):
        local_alternatives='SELECT EXISTS(SELECT 1 FROM business.items b WHERE '+ ' OR '.join('(b.id<a.id AND b.id='+str(i)+')' for i in range(65))+') FROM business.items a'
        check(local_alternatives,ordered=False) # Preserve the older local-filter OR capability.
    if args.subcase in (None, 'boolean_product_limits'):
        products=['(b.id'+op+'a.id OR b.amount'+op+'a.amount)' for op in ('<','<=','>','>=','<>','=')]+['(b.id<a.amount OR b.amount<a.id)']
        too_many='SELECT EXISTS(SELECT 1 FROM business.items b WHERE '+ ' AND '.join(products)+') FROM business.items a'
        evidence.append(native_oracle(too_many,ordered=False))
    for case_id, sql in (
        ('division_by_zero_branch', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OR MOD(b.id,0)>a.id) FROM business.items a'),
    ):
        if args.subcase not in (None, case_id):
            continue
        pending.append(native_oracle(sql,error=('XX000','division by zero')))
    (root/'boolean-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'scope':'bounded pure Boolean EXISTS branches through existing Mark/InitPlan; no execution or full regression'},indent=2)+'\n')
    print('PASS Boolean correlated EXISTS with NULL/NOT and branch demand gates',flush=True);return

def run_closeout_audit(*, ROOT, args, client, oracle, root):
    if args.subcase is not None and args.subcase not in (
        'offset_lag', 'offset_lead', 'correlated_any', 'correlated_all',
        'nested_exists', 'nested_scalar', 'scalar_uuid', 'scalar_blob',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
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
        if args.subcase not in (None, name):
            continue
        expected=oracle(sql.replace('business.items','items'));rows,errors,_,_=client.query(sql)
        results.append({'name':name,'sql':sql,'expected':expected,'actual':rows,'errors':errors,'matches':not errors and rows==expected})
    (root/'closeout-audit.json').write_text(json.dumps({'baseline':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'probes':results},indent=2)+'\n')
    print('AUDIT '+','.join(r['name']+('=pass' if r['matches'] else '=gap') for r in results),flush=True);return

def run_comparison_exists(*, args, check, evidence, native_oracle, root):
    if args.subcase is not None and args.subcase not in (
        'less_than', 'less_or_equal', 'greater_than', 'greater_or_equal',
        'not_equal', 'empty_rhs_with_nullable_outer', 'unused_throwing_projection', 'materialized_case',
        'grouped_filter', 'paired_inequalities', 'division_by_zero_key',
    ):
        raise ValueError(f'unknown comparison-exists subcase: {args.subcase}')
    for case_id, operator in (
        ('less_than', '<'),
        ('less_or_equal', '<='),
        ('greater_than', '>'),
        ('greater_or_equal', '>='),
        ('not_equal', '<>'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id'+operator+'a.id) AS inside,EXISTS(SELECT 1 FROM business.items b WHERE a.id'+operator+'b.id) AS outside FROM business.items a ORDER BY a.id')
    if args.subcase in (None, 'empty_rhs_with_nullable_outer'):
        check('SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.id<0) AS present FROM (VALUES (NULL::integer),(0),(22),(22)) a(id) ORDER BY a.id NULLS FIRST')
    if args.subcase in (None, 'unused_throwing_projection'):
        check('SELECT a.id,EXISTS(SELECT MOD(b.id,0) FROM business.items b WHERE b.label<>a.label AND b.id<4) AS present,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.label<a.label) AS absent FROM business.items a ORDER BY a.id')
    if args.subcase in (None, 'materialized_case'):
        check('WITH s AS MATERIALIZED(SELECT id FROM business.items WHERE id<3) SELECT a.id,CASE WHEN a.id<3 THEN EXISTS(SELECT 1 FROM s b WHERE b.id<a.id) ELSE false END AS present FROM business.items a ORDER BY a.id LIMIT 6')
    if args.subcase in (None, 'grouped_filter'):
        check('SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.id<2)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST')
    if args.subcase in (None, 'paired_inequalities'):
        check('SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.amount>a.amount) FROM business.items a')
    pending=[]
    for case_id, sql in (
        ('division_by_zero_key', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE MOD(b.id,0)<a.id) FROM business.items a'),
    ):
        if args.subcase not in (None, case_id):
            continue
        pending.append(native_oracle(sql,error=('XX000','division by zero')))
    (root/'comparison-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'scope':'single comparison correlated EXISTS through existing ANY mark; no new protocol or execution'},indent=2)+'\n')
    print('PASS correlated comparison EXISTS, NULL/empty/duplicates and combinations',flush=True);return

def run_compound_exists(*, args, check, evidence, native_oracle, root):
    if args.subcase is not None and args.subcase not in (
        'boolean_equality_and_range', 'bounded_id', 'paired_inequalities', 'not_exists_with_label',
        'null_and_duplicate_inputs', 'materialized_case', 'grouped_filter', 'exists_filter_with_slice',
        'disjunction_control', 'row_in_control',
    ):
        raise ValueError(f'unknown compound-exists subcase: {args.subcase}')
    for case_id, sql in (
        ('boolean_equality_and_range', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND b.id<a.id) AS matched FROM business.items a ORDER BY a.id'),
        ('bounded_id', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id>a.id AND b.id<=a.amount) AS matched FROM business.items a ORDER BY a.id'),
        ('paired_inequalities', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id AND b.amount>a.amount) FROM business.items a'),
        ('not_exists_with_label', 'SELECT a.id,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.label=a.label AND b.id<a.id) AS absent FROM business.items a ORDER BY a.id'),
        ('null_and_duplicate_inputs', 'SELECT a.id,a.n,EXISTS(SELECT 1 FROM business.items b WHERE b.id>=a.id AND b.id<a.n) AS present,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id>=a.id AND b.id<a.n) AS absent FROM (VALUES (0,1),(0,1),(NULL::integer,3),(2,NULL::integer),(NULL,NULL),(24,30)) a(id,n) ORDER BY a.id NULLS FIRST,a.n NULLS FIRST'),
        ('materialized_case', 'WITH s AS MATERIALIZED(SELECT id,active,label FROM business.items WHERE id<5) SELECT a.id,CASE WHEN a.id<4 THEN EXISTS(SELECT 1 FROM s b WHERE b.active=a.active AND b.id<a.id AND b.label=a.label) ELSE false END AS matched FROM business.items a ORDER BY a.id LIMIT 6'),
        ('grouped_filter', 'SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active AND b.id<a.id)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST'),
        ('exists_filter_with_slice', 'SELECT a.id FROM business.items a WHERE EXISTS(SELECT 1 FROM business.items b WHERE b.label=a.label AND b.id<a.id) ORDER BY a.id LIMIT 5'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    if args.subcase in (None, 'disjunction_control'):
        check('SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OR b.amount>a.amount) FROM business.items a')
    pending=[]
    for case_id, sql in (
        ('row_in_control', 'SELECT (a.id,a.amount) IN (SELECT b.id,b.amount FROM business.items b) FROM business.items a'),
    ):
        if args.subcase not in (None, case_id):
            continue
        evidence.append(native_oracle(sql,ordered=False))
    (root/'compound-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'scope':'truth-only conjunctive Mark, nullable/multi-column RHS; no full regression or execution'},indent=2)+'\n')
    print('PASS conjunctive correlated EXISTS with complete RHS truth semantics',flush=True);return

def run_conditional_nested_cardinality(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'case_prefix_skips_error', 'case_value_branch', 'coalesce_skips_fallback', 'coalesce_demands_fallback',
        'and_skips_rhs', 'or_skips_rhs', 'rollup_coalesce', 'case_null_test',
        'nullable_and', 'case_value_cardinality', 'coalesce_fallback_cardinality', 'case_predicate_cardinality',
        'nullable_and_cardinality',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('case_prefix_skips_error', 'SELECT a.id,(SELECT CASE WHEN b.id<2 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.active=b.active) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
        ('case_value_branch', 'SELECT a.id,(SELECT CASE WHEN b.id=0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.id=b.id) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('coalesce_skips_fallback', 'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id),(SELECT c.amount FROM business.items c WHERE c.active=b.active)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('coalesce_demands_fallback', 'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<0),(SELECT c.amount FROM business.items c WHERE c.id=b.id)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('and_skips_rhs', 'SELECT a.id,(SELECT (b.id<2 AND (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0) FROM business.items b WHERE b.id=a.id) FROM business.items a WHERE a.id>=2 ORDER BY a.id'),
        ('or_skips_rhs', 'SELECT a.id,(SELECT (b.id>=1 OR (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('rollup_coalesce', 'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id),(SELECT c.amount FROM business.items c WHERE c.active=b.active)) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
        ('case_null_test', 'SELECT a.id,(SELECT CASE WHEN (SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<0) IS NULL THEN (SELECT c.amount FROM business.items c WHERE c.id=b.id) ELSE CAST(NULL AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('nullable_and', 'SELECT a.id,(SELECT (CAST(NULL AS BOOLEAN) AND (SELECT c.amount FROM business.items c WHERE c.id=b.id)>1000) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    failures=[]
    for case_id, sql in (
        ('case_value_cardinality', 'SELECT a.id,(SELECT CASE WHEN b.id>=1 THEN (SELECT c.amount FROM business.items c WHERE c.active=b.active) ELSE CAST(NULL AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
        ('coalesce_fallback_cardinality', 'SELECT a.id,(SELECT COALESCE((SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<0),(SELECT c.amount FROM business.items c WHERE c.active=b.active)) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
        ('case_predicate_cardinality', 'SELECT a.id,(SELECT CASE WHEN (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0 THEN CAST(NULL AS BIGINT) ELSE CAST(NULL AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
        ('nullable_and_cardinality', 'SELECT a.id,(SELECT (CAST(NULL AS BOOLEAN) AND (SELECT c.amount FROM business.items c WHERE c.active=b.active)>0) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
        expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        failures.append({'sql':sql,'oracle':'DuckDB 2.0.0','pg_rows':expected,'pg_errors':pg_errors})
    (root/'conditional-nested-cardinality-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
    print('PASS conditional nested scalar '+str(len(evidence))+' native results and retained PG checks and '+str(len(failures))+' errors',flush=True);return

def run_correlated_quantified(*, args, check, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'equal_any', 'not_equal_any', 'less_any', 'less_equal_any',
        'greater_all', 'greater_equal_all', 'equal_all', 'not_equal_all',
        'in', 'not_in', 'filter_in', 'filter_not_less_all',
        'filter_unknown_any', 'table_correlated_any_all', 'literal_quantified_targets',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    left='(VALUES (1,1),(1,2),(1,CAST(NULL AS INTEGER)),(2,1),(3,CAST(NULL AS INTEGER)),(4,4),(CAST(NULL AS INTEGER),1)) a(k,v)'
    right='(VALUES (1,1),(1,1),(1,CAST(NULL AS INTEGER)),(2,3),(2,5),(4,CAST(NULL AS INTEGER)),(5,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) b(k,v)'
    for case_id, operation in (
        ('equal_any', '=ANY'),
        ('not_equal_any', '<>ANY'),
        ('less_any', '<ANY'),
        ('less_equal_any', '<=ANY'),
        ('greater_all', '>ALL'),
        ('greater_equal_all', '>=ALL'),
        ('equal_all', '=ALL'),
        ('not_equal_all', '<>ALL'),
        ('in', 'IN'),
        ('not_in', 'NOT IN'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql='SELECT a.k,a.v,a.v '+operation+'(SELECT b.v FROM '+right+' WHERE b.k=a.k) FROM '+left+' ORDER BY a.k NULLS FIRST,a.v NULLS FIRST'
        check(sql)
    for case_id, suffix in (
        ('filter_in', 'WHERE a.v IN(SELECT b.v FROM '+right+' WHERE b.k=a.k)'),
        ('filter_not_less_all', 'WHERE NOT(a.v<ALL(SELECT b.v FROM '+right+' WHERE b.k=a.k))'),
        ('filter_unknown_any', 'WHERE (a.v=ANY(SELECT b.v FROM '+right+' WHERE b.k=a.k)) IS UNKNOWN'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.k,a.v FROM '+left+' '+suffix+' ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'literal_quantified_targets'):
        for op in ('IN', 'NOT IN', '= ALL', '<> ANY', '< ANY', '>= ALL'):
            check(f'SELECT a.k,a.v,1 {op} (SELECT b.v::SMALLINT FROM {right} WHERE b.k=a.k) '
                  f'FROM {left} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'table_correlated_any_all'):
        check('SELECT a.id,a.id=ANY(SELECT b.id FROM business.items b WHERE b.active=a.active AND b.id<3),a.id<ALL(SELECT b.id FROM business.items b WHERE b.active=a.active AND b.id<3) FROM business.items a ORDER BY a.id')
    (root/'correlated-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'strict single-column comparisons over pure correlated relations; per-key NULL and empty input'},indent=2)+'\n')
    print('PASS correlated quantified '+str(len(evidence))+' PG results',flush=True);return

def run_correlated_slice(*, args, check, client, evidence, literal, oracle_client, query, root):
    rhs='(VALUES (1,1,7,1),(1,1,8,2),(1,1,8,2),(1,2,9,3),(2,1,NULL::integer,1),(2,1,9,2),(3,1,7,1),(3,2,8,1)) b(k,g,v,s)'
    lhs='(VALUES (1,7),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
    if args.subcase in (None, 'scalar_limit_and_offset'):
        check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    for case_id, clause in (
        ('membership_limit_and_offset', 'LIMIT 2 OFFSET 1'),
        ('membership_offset_only', 'OFFSET 2'),
        ('membership_limit_all', 'LIMIT ALL OFFSET 1'),
        ('membership_with_ties', 'FETCH FIRST 2 ROWS WITH TIES'),
        ('membership_offset_with_ties', 'OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES'),
        ('membership_zero_with_ties', 'OFFSET 1 ROW FETCH FIRST 0 ROWS WITH TIES'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,a.v IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v {clause}) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'scalar_distinct_offset'):
        check(f'SELECT a.k,a.v,(SELECT DISTINCT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.v LIMIT 1 OFFSET 2) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'scalar_distinct_on_offset'):
        check(f'SELECT a.k,a.v,(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC,b.v DESC LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'scalar_grouped_offset'):
        check(f'SELECT a.k,a.v,(SELECT MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g ORDER BY COUNT(*) DESC,b.g DESC LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'materialized_rhs'):
        check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,(SELECT b.v FROM rhs b WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'rollup_membership'):
        check(f'SELECT a.k,a.v,GROUPING(a.k,a.v),a.v IN(SELECT b.v FROM {rhs} WHERE b.k=COALESCE(a.k,1) ORDER BY b.s,b.v LIMIT 2 OFFSET 1) FROM {lhs} GROUP BY ROLLUP(a.k,a.v) ORDER BY GROUPING(a.k,a.v),a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'max_limit_membership'):
        check(f'SELECT a.k,a.v,a.v IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 9223372036854775807 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'saturated_offset'):
        check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 9223372036854775807 OFFSET 9223372036854775807) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'outer_sort_limits_scalar_demand'):
        check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 2 OFFSET 1) FROM {lhs} ORDER BY a.k DESC NULLS LAST,a.v LIMIT 1')
    if args.subcase in (None, 'zero_limit_scalar'):
        check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s,b.v LIMIT 0 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    peers='(VALUES (1,7),(1,8),(2,7)) a(k,v)'
    if args.subcase in (None, 'ties_with_different_sort_key'):
        check(f'SELECT a.k,a.v,a.v IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s FETCH FIRST 2 ROWS WITH TIES) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'ties_include_multiple_peers'):
        check('SELECT a.k,a.v,a.v IN(SELECT b.v FROM (VALUES (1,7,1),(1,8,1),(2,9,1)) b(k,v,s) WHERE b.k=a.k ORDER BY b.s FETCH FIRST 1 ROW WITH TIES) FROM '+peers+' ORDER BY a.k,a.v')
    for case_id, function in (('row_number_rhs', 'ROW_NUMBER'), ('rank_rhs', 'RANK')):
        if args.subcase not in (None, case_id):
            continue
        numbered=f'(SELECT k,g,v,s,{function}() OVER(PARTITION BY k ORDER BY v DESC NULLS FIRST,s DESC) AS seq FROM {rhs}) b'
        check(f'SELECT a.k,a.v,(SELECT b.seq FROM {numbered} WHERE b.k=a.k ORDER BY b.s,b.v,b.seq LIMIT 1 OFFSET 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    precise='(VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10),1),(1,1234567890123456789012345678.1234567891::numeric(38,10),2),(2,NULL::numeric(38,10),1)) b(k,v,s)'
    if args.subcase in (None, 'exact_decimal_scalar'):
        check(f'SELECT a.k,(SELECT b.v FROM {precise} WHERE b.k=a.k ORDER BY b.s LIMIT 1 OFFSET 1)=1234567890123456789012345678.1234567890::numeric(38,10) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k')
    if args.subcase in (None, 'exact_decimal_membership'):
        check(f'SELECT a.k,a.v IN(SELECT b.v FROM {precise} WHERE b.k=a.k ORDER BY b.s LIMIT 1 OFFSET 1) FROM (VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10)),(1,1234567890123456789012345678.1234567891::numeric(38,10)),(2,NULL::numeric(38,10))) a(k,v) GROUP BY a.k,a.v ORDER BY a.k,a.v NULLS FIRST')
    failures=[]
    for case_id, clause in (
        ('limit_cardinality', 'LIMIT 2 OFFSET 1'),
        ('ties_cardinality', 'OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql=f'SELECT (SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s {clause}) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST'
        rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
        assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,pg_errors)
        failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
    acl=[]
    if args.subcase in (None, 'zero_limit_column_acl', 'zero_limit_function_acl'):
        owned_role = owned_function = False
        try:
            query('CREATE ROLE lemo_slice_reader')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_slice_reader; GRANT SELECT(id,amount) ON business.items TO lemo_slice_reader')
            query('CREATE FUNCTION business.slice_key(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS '+literal('SELECT $1'))
            owned_function = True
            query('REVOKE EXECUTE ON FUNCTION business.slice_key(integer) FROM PUBLIC; SET ROLE lemo_slice_reader')
            for case_id, sql in (
                ('zero_limit_column_acl', 'SELECT a.k,(SELECT b.amount FROM business.items b WHERE b.id=a.k ORDER BY b.label LIMIT 0 OFFSET 1) FROM (VALUES (1),(2)) a(k)'),
                ('zero_limit_function_acl', 'SELECT a.k,(SELECT business.slice_key(b.id) FROM business.items b WHERE b.id=a.k ORDER BY b.id LIMIT 0 OFFSET 1) FROM (VALUES (1),(2)) a(k)'),
            ):
                if args.subcase not in (None, case_id):
                    continue
                rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='42501',(sql,rows,errors)
                acl.append({'sql':sql,'error':errors[0]['C']})
        finally:
            query('RESET ROLE')
            if owned_function:
                query('DROP FUNCTION business.slice_key(integer)')
            if owned_role:
                query('DROP OWNED BY lemo_slice_reader; DROP ROLE lemo_slice_reader')
    if args.subcase is not None and not (evidence or failures or acl):
        raise ValueError(f'unknown correlated-slice subcase: {args.subcase}')
    (root/'correlated-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'acl':acl},indent=2)+'\n')
    print('PASS correlated slice '+str(len(evidence))+' native results and retained PG checks and '+str(len(failures))+' cardinality errors and '+str(len(acl))+' ACL rejections',flush=True);return

def run_correlated_top_one(*, args, check, client, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'ascending_scalar', 'descending_scalar', 'offset_zero', 'offset_null',
        'in', 'not_in', 'less_any', 'greater_equal_all',
        'distinct_top_one', 'grouped_top_one', 'materialized_rhs', 'rollup_top_one',
        'throwing_projection_gate', 'throwing_order_gate',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    rhs='(VALUES (1,1,7,1),(1,1,8,2),(1,1,8,2),(2,1,NULL::integer,1),(2,1,9,2),(3,1,7,1),(3,2,8,1)) b(k,g,v,s)'
    lhs='(VALUES (1,7),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
    for case_id, order in (
        ('ascending_scalar', 'b.s ASC,b.v ASC'),
        ('descending_scalar', 'b.s DESC,b.v DESC'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY {order} LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    for case_id, operation in (
        ('in', 'IN'),
        ('not_in', 'NOT IN'),
        ('less_any', '< ANY'),
        ('greater_equal_all', '>= ALL'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,a.v {operation}(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    for case_id, offset in (
        ('offset_zero', 'OFFSET 0'),
        ('offset_null', 'OFFSET NULL'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1 {offset}) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'distinct_top_one'):
        check(f'SELECT a.k,a.v,(SELECT DISTINCT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.v DESC NULLS FIRST LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'grouped_top_one'):
        check(f'SELECT a.k,a.v,(SELECT MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g HAVING COUNT(*)>0 ORDER BY COUNT(*) DESC,b.g DESC LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'materialized_rhs'):
        check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,(SELECT b.v FROM rhs b WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'rollup_top_one'):
        check(f'SELECT a.k,a.v,GROUPING(a.k,a.v),(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s DESC,b.v DESC LIMIT 1) FROM {lhs} GROUP BY ROLLUP(a.k,a.v) ORDER BY GROUPING(a.k,a.v),a.k NULLS FIRST,a.v NULLS FIRST')
    gates=[]
    for case_id, body in (
        ('throwing_projection_gate', f'SELECT b.v/0 FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT 1'),
        # Native division yields Infinity here, so all s/0 keys tie.
        # Qualify that legal result without selecting an arbitrary peer.
        ('throwing_order_gate', f'SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s/0,b.v NULLS FIRST LIMIT 1'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql=f'SELECT ( {body} ) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST'
        check(sql)
        gates.append({'sql':sql,'oracle':'DuckDB 2.0.0'})
    (root/'correlated-top-one-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
    print('PASS correlated LIMIT 1 '+str(len(evidence))+' native results and retained PG checks and '+str(len(gates))+' gates',flush=True);return

def run_distinct_on(*, args, client, db, failed, literal, peer_endpoint, query, root, typed, worker_endpoint):
    if args.subcase is not None and args.subcase not in (
        'right_key_desc', 'nulls_first_descending_keys', 'hidden_distinct_key', 'compound_keys',
        'key_only', 'empty_result', 'left_source', 'boolean_key_slice',
        'lower_text_key', 'integer_division_key', 'constant_key', 'duplicate_output_labels',
        'single_key_filter', 'decimal_key', 'projected_uppercase', 'ordinary_distinct_control',
        'explicit_whole_row_winners', 'unordered_member_per_key', 'tied_winner_is_input_row', 'window_then_distinct',
        'distinct_after_aggregate', 'derived_filter_and_slice', 'nested_distinct', 'materialized_distinct_self_join',
        'union_opposite_winners', 'full_join_merged_key', 'describe_hidden_key', 'describe_window_projection',
        'describe_duplicate_labels', 'prepared_threshold_reuse', 'order_prefix_rejection', 'hidden_order_permission_and_cached_revoke',
    ):
        raise ValueError(f'unknown distinct-on subcase: {args.subcase}')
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
    query_ids = (
        'right_key_desc', 'nulls_first_descending_keys', 'hidden_distinct_key', 'compound_keys',
        'key_only', 'empty_result', 'left_source', 'boolean_key_slice',
        'window_then_distinct', 'distinct_after_aggregate', 'lower_text_key', 'integer_division_key',
        'derived_filter_and_slice', 'nested_distinct', 'materialized_distinct_self_join', 'union_opposite_winners',
        'full_join_merged_key', 'constant_key', 'duplicate_output_labels', 'single_key_filter',
        'decimal_key', 'projected_uppercase', 'ordinary_distinct_control',
    )
    for index, (case_id, sql) in enumerate(zip(query_ids, queries, strict=True)):
        if args.subcase not in (None, case_id):
            continue
        distinct_check(sql)
        if index in (0, 2, 13, 15):
            compiled = query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
            (root/('distinct-on-'+str(index)+'.bound')).write_text(compiled)
    if args.subcase in (None, 'explicit_whole_row_winners'):
        assert query('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k NULLS LAST,r DESC')==[['1','101'],['2','200'],['3','300'],['6','600'],[None,'300']]
    if args.subcase in (None, 'unordered_member_per_key'):
        # Without ORDER BY or with ties the chosen row is unspecified, but
        # each output must be an actual input row, once per NULL-safe key.
        rows=query('SELECT DISTINCT ON(k) k,r FROM business.using_right')
        assert len(rows)==5 and len({row[0] for row in rows})==5 and all(tuple(row) in {('1','100'),('1','101'),('2','200'),('3','300'),('6','600'),(None,'300')} for row in rows),rows
    if args.subcase in (None, 'tied_winner_is_input_row'):
        rows=query('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k')
        assert rows[0] in [['1','100'],['1','101']] and rows[1:]==[['2','200'],['3','300'],['6','600'],[None,'300']],rows
    schemas=[]
    for index, (case_id, sql) in enumerate((
        ('describe_hidden_key', queries[2]),
        ('describe_window_projection', queries[8]),
        ('describe_duplicate_labels', queries[18]),
    )):
        if args.subcase not in (None, case_id):
            continue
        rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors);fields=distinct_fields(desc)
        statement=('distinct_schema'+str(index)).encode();portal=('distinct_portal'+str(index)).encode()
        client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);assert distinct_fields(desc)==fields,(sql,fields,distinct_fields(desc))
        client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
        actual,errors,desc,_=client.read_until(b'Z');assert not errors and actual==rows and distinct_fields(desc)==fields,(sql,actual,rows,errors)
        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
        schemas.append({'sql':sql,'fields':fields})
    if args.subcase in (None, 'prepared_threshold_reuse'):
        query('PREPARE distinct_parameter(bigint) AS SELECT DISTINCT ON(k) k,r FROM business.using_right WHERE r>=$1 ORDER BY k,r DESC')
        for value in ['101','300','NULL']:
            distinct_check('EXECUTE distinct_parameter('+value+')','SELECT DISTINCT ON(k) k,r FROM using_right WHERE r>='+value+' ORDER BY k,r DESC')
        query('DEALLOCATE distinct_parameter')
    if args.subcase in (None, 'order_prefix_rejection'):
        failed('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY r,k','42P10')
    if args.subcase in (None, 'hidden_order_permission_and_cached_revoke'):
        owned_role = owned_statement = False
        try:
            query('CREATE ROLE lemo_reader LOGIN')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(k,r) ON business.using_right TO lemo_reader; SET ROLE lemo_reader')
            allowed = 'SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,r DESC'
            distinct_check(allowed)
            failed('SELECT DISTINCT ON(k) k,r FROM business.using_right ORDER BY k,tag','42501')
            query('PREPARE distinct_acl AS '+allowed)
            owned_statement = True
            query('RESET ROLE; REVOKE SELECT(r) ON business.using_right FROM lemo_reader; SET ROLE lemo_reader')
            failed('EXECUTE distinct_acl','42501')
            query('RESET ROLE; GRANT SELECT(r) ON business.using_right TO lemo_reader; SET ROLE lemo_reader')
            distinct_check('EXECUTE distinct_acl', allowed)
        finally:
            query('RESET ROLE')
            if owned_statement:
                query('DEALLOCATE distinct_acl')
            if owned_role:
                query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    (root/'distinct-on-acceptance.json').write_text(json.dumps({'checks':evidence,'describe_checks':schemas,'column_acl_and_cached_revoke':args.subcase in (None, 'hidden_order_permission_and_cached_revoke'),'unordered_and_tied_row_membership_checked':args.subcase in (None, 'unordered_member_per_key', 'tied_winner_is_input_row'),'independent_winners_checked':args.subcase in (None, 'explicit_whole_row_winners'),'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')
    print('PASS resident DISTINCT ON: '+str(len(evidence))+' ordered SQL comparisons, NULLs/duplicates, hidden keys, whole-row winners and nesting',flush=True)
    return

def run_distinct_quantified(*, args, check, client, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'asc_equal_any', 'asc_not_equal_all', 'asc_less_any', 'asc_greater_equal_all',
        'asc_in', 'asc_not_in', 'desc_equal_any', 'desc_not_equal_all',
        'desc_less_any', 'desc_greater_equal_all', 'desc_in', 'desc_not_in',
        'materialized_rhs', 'throwing_projection_gate', 'floating_key_gate', 'distinct_on_with_limit',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    rhs='(VALUES (1,1,1,1),(1,1,2,2),(2,1,NULL::integer,1),(2,1,7,2),(3,1,NULL::integer,1),(3,1,7,2),(3,2,8,1)) b(k,g,v,s)'
    lhs='(VALUES (1,1),(1,2),(2,7),(3,8),(4,9),(NULL::integer,1),(1,NULL::integer)) a(k,v)'
    for order in ['ASC','DESC']:
        for case_id, operation in (
            ('equal_any', '= ANY'),
            ('not_equal_all', '<> ALL'),
            ('less_any', '< ANY'),
            ('greater_equal_all', '>= ALL'),
            ('in', 'IN'),
            ('not_in', 'NOT IN'),
        ):
            if args.subcase not in (None, order.lower() + '_' + case_id):
                continue
            check(f'SELECT a.k,a.v,a.v {operation}(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s {order}) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'materialized_rhs'):
        check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,a.v IN(SELECT DISTINCT ON(b.g) b.v FROM rhs b WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    gates=[]
    for case_id, sql in (
        ('throwing_projection_gate', f'SELECT a.v IN(SELECT DISTINCT ON(b.g) b.v/0 FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s) FROM {lhs}'),
        ('floating_key_gate', f'SELECT a.v IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k::real=a.k ORDER BY b.g,b.s) FROM {lhs}'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
        gates.append({'sql':sql,'oracle':'DuckDB 2.0.0'})
    if args.subcase in (None, 'distinct_on_with_limit'):
        check(f'SELECT a.k,a.v,a.v IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s LIMIT 1) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    (root/'distinct-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
    print('PASS DISTINCT ON quantified '+str(len(evidence))+' native results and retained PG checks and '+str(len(gates))+' gates',flush=True);return

def run_distinct_scalar(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'correlate_id', 'boolean_desc', 'boolean_asc', 'rollup_scalar',
        'inline_rhs', 'null_first_winner', 'materialized_rhs', 'compound_key',
        'unneeded_case_branch', 'multiple_labels', 'duplicate_payload_different_groups', 'null_payload_different_groups',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('correlate_id', 'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.id=a.id ORDER BY b.active,b.amount DESC) FROM business.items a ORDER BY a.id'),
        ('boolean_desc', 'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.active,b.id DESC) FROM business.items a ORDER BY a.id'),
        ('boolean_asc', 'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.active,b.id ASC) FROM business.items a ORDER BY a.id'),
        ('rollup_scalar', 'SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM business.items b WHERE b.id=a.id AND b.id<2 ORDER BY b.active,b.id DESC) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
        ('inline_rhs', 'WITH rhs AS (SELECT id,active,amount FROM business.items) SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM rhs b WHERE b.active=a.active ORDER BY b.active,b.id DESC) FROM rhs a ORDER BY a.id'),
        ('null_first_winner', 'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (1,1,CAST(NULL AS INTEGER),1),(1,1,7,2),(2,1,8,1)) b(k,g,v,s) WHERE b.k=a.k ORDER BY b.g,b.s) FROM (VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k) ORDER BY a.k NULLS FIRST'),
        ('materialized_rhs', 'WITH rhs AS MATERIALIZED (SELECT id,active,amount FROM business.items) SELECT a.id,(SELECT DISTINCT ON(b.active) b.amount FROM rhs b WHERE b.active=a.active ORDER BY b.active,b.id DESC) FROM rhs a ORDER BY a.id'),
        ('compound_key', 'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (1,1,1,7,2),(1,1,1,8,1),(1,2,1,9,1)) b(k,j,g,v,s) WHERE b.k=a.k AND b.j=a.j ORDER BY b.g,b.s) FROM (VALUES (1,1),(1,2),(2,1)) a(k,j) ORDER BY a.k,a.j'),
        ('unneeded_case_branch', 'SELECT CASE WHEN a.id<0 THEN (SELECT DISTINCT ON(b.label) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.label,b.id DESC) ELSE NULL END FROM business.items a ORDER BY a.id'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    failures=[]
    for case_id, sql in (
        ('multiple_labels', 'SELECT a.id,(SELECT DISTINCT ON(b.label) b.amount FROM business.items b WHERE b.active=a.active ORDER BY b.label,b.id DESC) FROM business.items a ORDER BY a.id'),
        ('duplicate_payload_different_groups', 'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (1,1,7),(1,2,7),(2,1,NULL::integer),(2,2,NULL::integer)) b(k,g,v) WHERE b.k=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k) ORDER BY a.k'),
        ('null_payload_different_groups', 'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (2,1,NULL::integer),(2,2,NULL::integer)) b(k,g,v) WHERE b.k=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k) ORDER BY a.k'),
    ):
        if args.subcase not in (None, case_id):
            continue
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
        failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
    (root/'distinct-scalar-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
    print('PASS ordered DISTINCT ON scalar '+str(len(evidence))+' native results and retained PG checks and '+str(len(failures))+' cardinality errors',flush=True);return

def run_domain_adoption(*, args, client, native_baseline, oracle, root):
    from sql_domain_cases import run as run_domain_cases
    run_domain_cases(client, oracle, root, native_baseline, subcase=args.subcase)
    return

def run_extension_assessment(*, args, client, db, literal, peer_endpoint, query, root, worker_endpoint):
    extension_rejection_cases = (
        'recursive_union_all',
        'recursive_union_distinct',
        'recursive_unused',
        'lateral_series',
        'rows_from_zip',
        'rows_from_combined_ordinal',
        'unnest',
        'sample_custom_handler',
        'sample_bernoulli_zero',
        'sample_qualified_bernoulli_full',
        'sample_system_zero',
        'sample_system_full_seed',
        'sample_derived',
        'sample_materialized_cte',
        'sample_empty_consumer',
    )

    def check_extension_assessment(selected, udf_supported=None, rejected=None):
        if selected is None or selected in extension_rejection_cases:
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
        if selected is None or selected.startswith('integer_execution_'):
            supported=[]
            for case_id, (sql,wanted) in [
                ('integer_execution_target_list', ("SELECT id,generate_series(1,3) FROM business.items WHERE id=0",[('0',str(i)) for i in range(1,4)])),
                # The fixture's day column is 2026-10-23. Neither the field
                # nor its numeric consumers get individual PG observations.
                ('integer_execution_nested_extract', (
                    "SELECT id,generate_series(1,(abs(EXTRACT(day FROM day))+1)::integer) "
                    "FROM business.items WHERE id=1",
                    [('1', str(i)) for i in range(1, 25)])),
                ('integer_execution_cross_join', ("SELECT a.id,s.v FROM business.items a CROSS JOIN generate_series(1,3) s(v) WHERE a.id=0",[('0',str(i)) for i in range(1,4)])),
                ('integer_execution_with_ordinality', ("SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN generate_series(1,3) WITH ORDINALITY s(v,n) WHERE a.id=0",[('0',str(i),str(i)) for i in range(1,4)])),
            ]:
                if selected not in (None, case_id):
                    continue
                assert Counter(map(tuple,query(sql)))==Counter(wanted),sql;supported.append(sql)
        if selected is None or selected.startswith('bernoulli_descriptor_'):
            for case_id, sql in [
                ('bernoulli_descriptor_zero_percent', "SELECT id FROM business.items TABLESAMPLE BERNOULLI (0)"),
                ('bernoulli_descriptor_qualified_full_seed', "SELECT id FROM business.items TABLESAMPLE pg_catalog.bernoulli (100) REPEATABLE (0)"),
                ('bernoulli_descriptor_nested_fractional_seed', "SELECT id FROM (SELECT id FROM business.items TABLESAMPLE BERNOULLI (12.3456789) REPEATABLE (42)) s"),
                ('bernoulli_descriptor_materialized_cte', "WITH s AS MATERIALIZED (SELECT id FROM business.items TABLESAMPLE BERNOULLI (50)) SELECT id FROM s"),
                ('bernoulli_descriptor_empty_consumer', "SELECT id FROM business.items TABLESAMPLE BERNOULLI (0) WHERE FALSE LIMIT 0"),
            ]:
                if selected not in (None, case_id):
                    continue
                wire=query("SELECT lemo_compile("+literal(sql)+")")[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'input_sample 1' in wire and 'sample_method 1' in wire,(sql,wire)
                if '12.3456789' in sql:
                    assert '12.3456789' in wire,(sql,wire)
        if selected in (None, 'prepared_sample'):
            # Parameterized Prepare/Describe must not execute its NULL placeholders.
            query('PREPARE sample_describe(double precision,bigint) AS SELECT id FROM business.items TABLESAMPLE BERNOULLI ($1) REPEATABLE ($2)')
            query('DEALLOCATE sample_describe')
        if selected is None or selected.startswith('row_dependent_descriptor_'):
            row_series_descriptors=[
                ('row_dependent_descriptor_integer', "SELECT generate_series(1,id) FROM business.items"),
                ('row_dependent_descriptor_bigint', "SELECT generate_series(1,id::bigint) FROM business.items"),
                ('row_dependent_descriptor_coalesce', "SELECT generate_series(1,COALESCE(id,0)) FROM business.items"),
                ('row_dependent_descriptor_case_expression', "SELECT generate_series(1,CASE WHEN id>0 THEN id ELSE 0 END) FROM business.items"),
                ('row_dependent_descriptor_grouped_target', "SELECT generate_series(1,id) FROM business.items GROUP BY id"),
                ('row_dependent_descriptor_sorted_slice', "SELECT generate_series(1,id) FROM business.items ORDER BY id LIMIT 3 OFFSET 1"),
                ('row_dependent_descriptor_grouping_key', "SELECT id FROM business.items GROUP BY id,generate_series(1,id)"),
                ('row_dependent_descriptor_window_partition', "SELECT count(*) OVER (PARTITION BY generate_series(1,id)) FROM business.items"),
            ]
            for case_id, sql in row_series_descriptors:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'project_set 1' in wire,(sql,wire)
        if selected is None or selected.startswith('scalar_descriptor_'):
            scalar_series_descriptors=[
                ('scalar_descriptor_coalesce', 'SELECT generate_series(1,COALESCE(id,0)) FROM business.items'),
                ('scalar_descriptor_greatest', 'SELECT generate_series(1,greatest(id,1)) FROM business.items'),
                ('scalar_descriptor_least', 'SELECT generate_series(1,least(id,3)) FROM business.items'),
                ('scalar_descriptor_in_case', 'SELECT generate_series(1,CASE WHEN id IN (id,1,NULL) THEN 2 ELSE 0 END) FROM business.items'),
                ('scalar_descriptor_cast_text_to_integer', 'SELECT generate_series(1,CAST(label AS integer)) FROM business.items'),
                ('scalar_descriptor_length_cast_bigint', 'SELECT generate_series(1,length(CAST(id::bigint AS text))) FROM business.items'),
                ('scalar_descriptor_absolute_constants', 'SELECT generate_series(abs(-2),abs(-5))'),
                ('scalar_descriptor_absolute_column', 'SELECT generate_series(1,abs(id)) FROM business.items'),
                ('scalar_descriptor_modulo', 'SELECT generate_series(1,mod(id,3)) FROM business.items'),
                ('scalar_descriptor_negation', 'SELECT generate_series(1,-id) FROM business.items WHERE id<0'),
                ('scalar_descriptor_length_column', 'SELECT generate_series(1,length(label)) FROM business.items'),
                ('scalar_descriptor_nested_string_functions', "SELECT generate_series(1,length(replace(upper(label),'A','xyz'))) FROM business.items"),
                ('scalar_descriptor_like_case', "SELECT generate_series(1,CASE WHEN label LIKE 'a%' THEN length(label) ELSE 0 END) FROM business.items"),
                ('scalar_descriptor_cast_double_to_bigint', 'SELECT generate_series(1,CAST(id::double precision AS bigint)) FROM business.items'),
                ('scalar_descriptor_power_cast', 'SELECT generate_series(1,CAST(power(id::double precision,2::double precision) AS bigint)) FROM business.items'),
                ('scalar_descriptor_nested_series', 'SELECT generate_series(1,abs(generate_series(1,id))) FROM business.items'),
                ('scalar_descriptor_parallel_targets', 'SELECT generate_series(1,abs(id)),generate_series(1,mod(id,3)) FROM business.items'),
                ('scalar_descriptor_null_argument', 'SELECT generate_series(1,abs(NULL::integer))'),
                ('scalar_descriptor_grouped_target', 'SELECT generate_series(1,abs(id)) FROM business.items GROUP BY id'),
                ('scalar_descriptor_lateral_ordinality', 'SELECT a.id,s.v,s.n FROM business.items a LEFT JOIN LATERAL generate_series(1,abs(a.id)) WITH ORDINALITY s(v,n) ON TRUE'),
                ('scalar_descriptor_rows_from_ordinality', "SELECT s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,length(a.label)),generate_series(1,abs(a.id))) WITH ORDINALITY s(x,y,n)"),
            ]
            for case_id, sql in scalar_series_descriptors:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'generator ' in wire,(sql,wire)
        if selected is None or selected.startswith('scalar_admission_'):
            for case_id, sql in [
                ('scalar_admission_subquery', 'SELECT generate_series(1,(SELECT 3))'),
                ('scalar_admission_aggregate', 'SELECT generate_series(1,count(*)::integer) FROM business.items'),
                ('scalar_admission_window', 'SELECT generate_series(1,row_number() OVER()) FROM business.items'),
                ('scalar_admission_volatile', 'SELECT generate_series(1,CAST(random()*3 AS integer))'),
                ('scalar_admission_nested_volatile', 'SELECT generate_series(1,COALESCE(id,CAST(random()*3 AS integer))) FROM business.items'),
            ]:
                if selected not in (None, case_id):
                    continue
                rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        if selected is None or selected.startswith('arithmetic_descriptor_'):
            arithmetic_series_descriptors=[
                ('arithmetic_descriptor_integer_constants', 'SELECT generate_series(1+1,3*2,3-2)'),
                ('arithmetic_descriptor_bigint_constants', 'SELECT generate_series(1::bigint+1,3::bigint*2,3::bigint-2)'),
                ('arithmetic_descriptor_addition', 'SELECT generate_series(1,id+1) FROM business.items'),
                ('arithmetic_descriptor_subtraction', 'SELECT generate_series(1,id-1) FROM business.items'),
                ('arithmetic_descriptor_sorted_multiplication', 'SELECT generate_series(1,id*2) FROM business.items ORDER BY id LIMIT 3'),
                ('arithmetic_descriptor_grouped_addition', 'SELECT generate_series(1,id+1) FROM business.items GROUP BY id'),
                ('arithmetic_descriptor_nested_parallel', 'SELECT generate_series(1,generate_series(1,3)+1),generate_series(10,12)'),
                ('arithmetic_descriptor_null_addition', 'SELECT generate_series(1,NULL::integer+1)'),
                ('arithmetic_descriptor_empty_overflow', 'SELECT generate_series(1,id+2147483647) FROM business.items WHERE FALSE'),
                ('arithmetic_descriptor_lateral_ordinality', 'SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id+1) WITH ORDINALITY s(v,n)'),
                ('arithmetic_descriptor_rows_from_ordinality', 'SELECT s.x,s.y,s.n FROM business.items a LEFT JOIN LATERAL ROWS FROM(generate_series(1,a.id+1),generate_series(10,12*2)) WITH ORDINALITY s(x,y,n) ON TRUE'),
            ]
            for case_id, sql in arithmetic_series_descriptors:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'generator ' in wire,(sql,wire)
        if selected is None or selected.startswith('lateral_normalization_'):
            lateral_series_forms=[
                ('lateral_normalization_absolute_bound', ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,abs(a.id)) s(v)",
                 "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,abs(a.id)) AS v) s")),
                ('lateral_normalization_arithmetic_bound', ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id+1) s(v)",
                 "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id+1) AS v) s")),
                ('lateral_normalization_explicit_correlation', ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v)",
                 "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s")),
                ('lateral_normalization_implicit_correlation', ("SELECT a.id,s.v FROM business.items a CROSS JOIN generate_series(1,a.id) s(v)",
                 "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s")),
                ('lateral_normalization_left_join_predicate', ("SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL generate_series(1,a.id) s(v) ON s.v=a.id",
                 "SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s ON s.v=a.id")),
                ('lateral_normalization_bigint_bound', ("SELECT a.id,s.x FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id::bigint) s(x)",
                 "SELECT a.id,s.x FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id::bigint) AS x) s")),
                ('lateral_normalization_left_join_nullable_bound', ("SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) s(v) ON TRUE",
                 "SELECT a.id,s.v FROM business.items a LEFT JOIN LATERAL (SELECT generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) AS v) s ON TRUE")),
                ('lateral_normalization_chained_correlation', ("SELECT a.id,s.v,t.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v) CROSS JOIN LATERAL generate_series(1,s.v) t(v)",
                 "SELECT a.id,s.v,t.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS v) s CROSS JOIN LATERAL (SELECT generate_series(1,s.v) AS v) t")),
                ('lateral_normalization_nested_capture', ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT x.v FROM LATERAL generate_series(1,a.id) x(v)) s",
                 "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT x.v FROM LATERAL (SELECT generate_series(1,a.id) AS v) x) s")),
                ('lateral_normalization_constant_bound', ("SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,3) s(v)",
                 "SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,3) AS v) s")),
            ]
            for case_id, (sql,derived) in lateral_series_forms:
                if selected not in (None, case_id):
                    continue
                actual=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                expected=query('SELECT pg_catalog.lemo_compile('+literal(derived)+')')[0][0]
                assert actual==expected and actual.startswith('LEMO_NATIVE_QUERY '),(sql,derived,actual,expected)
        if selected in (None, 'lateral_admission'):
            for sql in [
                "SELECT s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id/1) s(v)",
            ]:
                rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        if selected is None or selected.startswith(('rows_from_descriptor_', 'rows_from_admission_')):
            rows_from_forms=[
                ('rows_from_descriptor_arithmetic_bounds', ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id+1),generate_series(10,12*2)) s(x,y)",
                 "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id+1) AS x,generate_series(10,12*2) AS y) s")),
                ('rows_from_descriptor_constant_pair', ("SELECT s.x,s.y FROM ROWS FROM(generate_series(1,2),generate_series(10,12)) s(x,y)",
                 "SELECT s.x,s.y FROM (SELECT generate_series(1,2) AS x,generate_series(10,12) AS y) s")),
                ('rows_from_descriptor_mixed_three_series', ("SELECT s.x,s.y,s.z FROM ROWS FROM(generate_series(1,2),generate_series(10::bigint,12),generate_series(NULL::bigint,20)) s(x,y,z)",
                 "SELECT s.x,s.y,s.z FROM (SELECT generate_series(1,2) AS x,generate_series(10::bigint,12) AS y,generate_series(NULL::bigint,20) AS z) s")),
                ('rows_from_descriptor_explicit_correlation', ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10,12)) s(x,y)",
                 "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s")),
                ('rows_from_descriptor_implicit_correlation', ("SELECT a.id,s.x,s.y FROM business.items a,ROWS FROM(generate_series(1,a.id),generate_series(10,12)) s(x,y)",
                 "SELECT a.id,s.x,s.y FROM business.items a,LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s")),
                ('rows_from_descriptor_left_join_predicate', ("SELECT a.id,s.x,s.y FROM business.items a LEFT JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10,12)) s(x,y) ON s.x=a.id",
                 "SELECT a.id,s.x,s.y FROM business.items a LEFT JOIN LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s ON s.x=a.id")),
                ('rows_from_descriptor_nullable_bound', ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END),generate_series(10,12)) s(x,y)",
                 "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) AS x,generate_series(10,12) AS y) s")),
                ('rows_from_descriptor_zero_step', ("SELECT s.x,s.y FROM ROWS FROM(generate_series(1,3,0),generate_series(3,1)) s(x,y)",
                 "SELECT s.x,s.y FROM (SELECT generate_series(1,3,0) AS x,generate_series(3,1) AS y) s")),
                ('rows_from_descriptor_repeated_series', ("SELECT s.x,s.y FROM ROWS FROM(generate_series(1,2),generate_series(1,2)) s(x,y)",
                 "SELECT s.x,s.y FROM (SELECT generate_series(1,2) AS x,generate_series(1,2) AS y) s")),
                ('rows_from_descriptor_nested_capture', ("SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT z.x,z.y FROM LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10,12)) z(x,y)) s",
                 "SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT z.x,z.y FROM LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) z) s")),
            ]
            for case_id, (sql,derived) in rows_from_forms:
                if selected not in (None, case_id):
                    continue
                actual=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                expected=query('SELECT pg_catalog.lemo_compile('+literal(derived)+')')[0][0]
                assert actual==expected and actual.startswith('LEMO_NATIVE_QUERY '),(sql,derived,actual,expected)
            for case_id, sql in [
                ('rows_from_admission_division_in_bound', 'SELECT s.x FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id/1),generate_series(10,12)) s(x,y)'),
                ('rows_from_admission_mixed_generator', 'SELECT * FROM ROWS FROM(generate_series(1,2),unnest(ARRAY[1,2])) s(x,y)'),
                ('rows_from_admission_too_many_generators', 'SELECT * FROM ROWS FROM('+','.join('generate_series(1,2)' for _ in range(33))+') s'),
            ]:
                if selected not in (None, case_id):
                    continue
                rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        if selected is None or selected.startswith('rows_from_cached_describe_'):
            for variant, with_lateral in [('uncorrelated', False), ('lateral', True)]:
                for mode_name in ('generic', 'custom'):
                    if selected not in (None, f'rows_from_cached_describe_{variant}_{mode_name}'):
                        continue
                    mode = f'force_{mode_name}_plan'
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
        if selected is None or selected.startswith(('rows_from_ordinal_descriptor_', 'rows_from_ordinal_admission_')):
            rows_from_ordinal_forms=[
                ('rows_from_ordinal_descriptor_constant_pair', ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(1,2),generate_series(10,12)) WITH ORDINALITY s(x,y,n)",1)),
                ('rows_from_ordinal_descriptor_filtered_three_series', ("SELECT s.x,s.y,s.z,s.n FROM ROWS FROM(generate_series(1,2),generate_series(10::bigint,12),generate_series(100::bigint,103)) WITH ORDINALITY s(x,y,z,n) WHERE s.n>2",2)),
                ('rows_from_ordinal_descriptor_null_and_reverse_bounds', ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(NULL::integer,2),generate_series(3::bigint,1)) WITH ORDINALITY s(x,y,n)",1)),
                ('rows_from_ordinal_descriptor_zero_step', ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(1,3,0),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)",1)),
                ('rows_from_ordinal_descriptor_implicit_correlation', ("SELECT a.id,s.x,s.y,s.n FROM business.items a,ROWS FROM(generate_series(1,a.id),generate_series(10,a.id::bigint)) WITH ORDINALITY s(x,y,n)",1)),
                ('rows_from_ordinal_descriptor_left_join_predicate', ("SELECT a.id,s.x,s.y,s.n FROM business.items a LEFT JOIN LATERAL ROWS FROM(generate_series(1,2),generate_series(10,a.id::bigint)) WITH ORDINALITY s(x,y,n) ON s.n>1",1)),
                ('rows_from_ordinal_descriptor_nullable_bound', ("SELECT a.id,s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)",1)),
                ('rows_from_ordinal_descriptor_repeated_series', ("SELECT s.x,s.y,s.n FROM ROWS FROM(generate_series(1,2),generate_series(1,2)) WITH ORDINALITY s(x,y,n)",1)),
            ]
            for case_id, (sql,extra) in rows_from_ordinal_forms:
                if selected not in (None, case_id):
                    continue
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
            for case_id, sql in [
                ('rows_from_ordinal_admission_nested_capture', 'SELECT s.x FROM business.items a CROSS JOIN LATERAL (SELECT z.x FROM LATERAL ROWS FROM(generate_series(1,2),generate_series(1,a.id)) WITH ORDINALITY z(x,y,n)) s'),
                ('rows_from_ordinal_admission_mixed_generator', 'SELECT * FROM ROWS FROM(generate_series(1,2),unnest(ARRAY[1,2])) WITH ORDINALITY s(x,y,n)'),
                ('rows_from_ordinal_admission_too_many_generators', 'SELECT * FROM ROWS FROM('+','.join('generate_series(1,2)' for _ in range(33))+') WITH ORDINALITY s'),
            ]:
                if selected not in (None, case_id):
                    continue
                if case_id == 'rows_from_ordinal_admission_nested_capture':
                    continue  # Compile and execution outcomes are checked above.
                rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        if selected is None or selected.startswith('rows_from_ordinal_cached_describe_'):
            for variant, with_lateral in [('uncorrelated', False), ('lateral', True)]:
                for mode_name in ('generic', 'custom'):
                    if selected not in (None, f'rows_from_ordinal_cached_describe_{variant}_{mode_name}'):
                        continue
                    mode = f'force_{mode_name}_plan'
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
        if selected is None or selected.startswith('parallel_descriptor_'):
            parallel_target_forms=[
                ('parallel_descriptor_three_series', ("SELECT generate_series(1,2) AS a,generate_series(10,12) AS b,generate_series(NULL::bigint,20) AS c",2,3)),
                ('parallel_descriptor_sorted_slice', ("SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y FROM business.items a ORDER BY a.id LIMIT 3 OFFSET 1",1,3)),
                ('parallel_descriptor_order_by_series', ("SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y FROM business.items a ORDER BY x",1,2)),
                ('parallel_descriptor_grouping_keys', ("SELECT generate_series(1,2) AS x,generate_series(10,12) AS y,count(*) FROM business.items GROUP BY x,y",1,0)),
                ('parallel_descriptor_window_partition', ("SELECT generate_series(1,2) AS x,generate_series(10,12) AS y,row_number() OVER(PARTITION BY generate_series(1,2),generate_series(10,12)) FROM business.items",1,1)),
                ('parallel_descriptor_repeated_order_keys', ("SELECT generate_series(1,2) AS x,generate_series(1,2) AS y ORDER BY 1,2",1,2)),
                ('parallel_descriptor_zero_step', ("SELECT generate_series(1,3,0) AS x,generate_series(3,1) AS y",1,3)),
                ('parallel_descriptor_lateral_projection', ("SELECT s.x,s.y FROM business.items a CROSS JOIN LATERAL (SELECT generate_series(1,a.id) AS x,generate_series(10,12) AS y) s",1,3)),
            ]
            for case_id, (sql,extra,phase) in parallel_target_forms:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'additional_generators '+str(extra) in wire and 'phase '+str(phase) in wire,(sql,wire)
            if selected in (None, 'parallel_descriptor_repeated_targets'):
                repeated_target='SELECT generate_series(1,2) AS a,generate_series(1,2) AS b'
                assert query('SELECT pg_catalog.lemo_compile('+literal(repeated_target)+')')[0][0].startswith('LEMO_NATIVE_QUERY ')
        if selected is None or selected.startswith(('layered_descriptor_', 'layered_admission_')):
            layered_target_forms=[
                ('layered_descriptor_nested_bound', ('SELECT generate_series(1,generate_series(1,3))',1)),
                ('layered_descriptor_both_bounds', ('SELECT generate_series(generate_series(1,3),generate_series(2,4))',1)),
                ('layered_descriptor_parallel_series', ('SELECT generate_series(1,generate_series(1,3)),generate_series(2,4)',1)),
                ('layered_descriptor_bigint_nested', ('SELECT generate_series(1::bigint,generate_series(1::bigint,3))',1)),
                ('layered_descriptor_mixed_integer_cast', ('SELECT generate_series(1::bigint,generate_series(1,3)::bigint)',1)),
                ('layered_descriptor_limit_subquery', ('SELECT 42 LIMIT (SELECT generate_series(1::bigint,generate_series(1::bigint,1)))',1)),
                ('layered_descriptor_sorted_slice', ('SELECT generate_series(1,generate_series(1,2)) AS x,generate_series(10,12) FROM business.items a ORDER BY a.id LIMIT 3 OFFSET 1',1)),
                ('layered_descriptor_order_by_series', ('SELECT generate_series(1,generate_series(1,a.id)) AS x FROM business.items a ORDER BY x',1)),
                ('layered_descriptor_grouped_parallel', ('SELECT generate_series(1,2) AS a,generate_series(10,12) AS b FROM business.items GROUP BY a',1)),
                ('layered_descriptor_grouped_layers', ('SELECT generate_series(1,generate_series(1,3)) AS a,generate_series(1,3) AS b FROM business.items GROUP BY a',2)),
                ('layered_descriptor_having', ('SELECT generate_series(1,3) AS a,generate_series(1,generate_series(1,3)) AS b FROM business.items GROUP BY a HAVING count(*)>0',1)),
                ('layered_descriptor_window_partition', ('SELECT generate_series(1,generate_series(1,3)),row_number() OVER(PARTITION BY generate_series(1,3)) FROM business.items',1)),
                ('layered_descriptor_distinct_on', ('SELECT DISTINCT ON(a.id) a.id,generate_series(1,generate_series(1,3)) FROM business.items a ORDER BY a.id LIMIT 2',1)),
                ('layered_descriptor_null_bound', ('SELECT generate_series(1,generate_series(NULL::integer,3)),generate_series(3,1)',1)),
                ('layered_descriptor_empty_consumer', ('SELECT generate_series(1,generate_series(1,3,0)) FROM business.items a WHERE FALSE',1)),
            ]
            for case_id, (sql,extra_layers) in layered_target_forms:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert 'additional_project_sets '+str(extra_layers) in wire,(sql,wire)
            for case_id, sql in [
                ('layered_admission_division_in_bound', 'SELECT generate_series(1,generate_series(1,3)/1)'),
                ('layered_admission_from_nested_series', 'SELECT * FROM generate_series(1,generate_series(1,3))'),
                ('layered_admission_nested_unnest', 'SELECT generate_series(1,unnest(ARRAY[1,2]))'),
            ]:
                if selected not in (None, case_id):
                    continue
                rows,errors,_,_=client.query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')
                assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        if selected is None or selected.startswith('parallel_cached_describe_'):
            for mode_name in ('generic', 'custom'):
                if selected not in (None, f'parallel_cached_describe_{mode_name}'):
                    continue
                mode = f'force_{mode_name}_plan'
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
            if selected is not None:
                query('SET plan_cache_mode=auto')
        if selected is None or selected.startswith('layered_cached_describe_'):
            for mode_name in ('generic', 'custom'):
                if selected not in (None, f'layered_cached_describe_{mode_name}'):
                    continue
                mode = f'force_{mode_name}_plan'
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
        if selected is None or selected.startswith('ordinal_lateral_normalization_'):
            ordinal_lateral_forms=[
                ('ordinal_lateral_normalization_explicit', "SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) WITH ORDINALITY s(v,n)"),
                ('ordinal_lateral_normalization_implicit', "SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN generate_series(1,a.id) WITH ORDINALITY s(v,n)"),
                ('ordinal_lateral_normalization_left_bigint', "SELECT a.id,s.v,s.n FROM business.items a LEFT JOIN LATERAL generate_series(1,a.id::bigint) WITH ORDINALITY s(v,n) ON s.v=a.id"),
                ('ordinal_lateral_normalization_reverse_filtered', "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(a.id,1,-1) WITH ORDINALITY s(v,n) WHERE s.n>1"),
                ('ordinal_lateral_normalization_nullable', "SELECT s.v,s.n FROM business.items a LEFT JOIN LATERAL generate_series(1,CASE WHEN a.id>0 THEN a.id ELSE NULL END) WITH ORDINALITY s(v,n) ON TRUE"),
                ('ordinal_lateral_normalization_zero_step', "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,3,0) WITH ORDINALITY s(v,n)"),
                ('ordinal_lateral_normalization_empty_reverse', "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(3,1) WITH ORDINALITY s(v,n)"),
            ]
            for case_id, sql in ordinal_lateral_forms:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and 'input_kind 2' in wire and 'input_lateral 1' in wire and 'input_generator 1' in wire,(sql,wire)
            ancestor_ordinal="SELECT s.v FROM business.items a CROSS JOIN LATERAL (SELECT x.v FROM LATERAL generate_series(1,a.id) WITH ORDINALITY x(v,n)) s"
            ancestor_ordinal_forms=[('ordinal_lateral_normalization_ancestor', ancestor_ordinal),
                ('ordinal_lateral_normalization_deep_ancestor', "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL (SELECT t.v,t.n FROM LATERAL (SELECT x.v,x.n FROM LATERAL generate_series(1,a.id) WITH ORDINALITY x(v,n)) t) s"),
                ('ordinal_lateral_normalization_two_ancestor_sources', "SELECT s.v,s.n FROM business.items a CROSS JOIN LATERAL (SELECT x.v,x.n FROM business.items b CROSS JOIN LATERAL generate_series(1,COALESCE(a.id,0)+b.id) WITH ORDINALITY x(v,n)) s"),
                ('ordinal_lateral_normalization_ancestor_rows_from', "SELECT s.v,s.w,s.n FROM business.items a LEFT JOIN LATERAL (SELECT x.v,x.w,x.n FROM business.items b CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id+b.id),generate_series(10::bigint,a.id::bigint)) WITH ORDINALITY x(v,w,n)) s ON true"),
            ]
            for case_id, sql in ancestor_ordinal_forms:
                if selected not in (None, case_id):
                    continue
                wire=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
                assert wire.startswith('LEMO_NATIVE_QUERY ') and '__lemo_native_outer_ref' in wire,(sql,wire)
        if selected is None or selected.startswith('lateral_cached_describe_'):
            # Repeated Bind/Describe consumes the cached normalized Query but
            # never Execute; varying/null controls must not shift capture levels.
            for variant, with_ordinality in [('plain', False), ('ordinality', True)]:
                for mode_name in ('generic', 'custom'):
                    if selected not in (None, f'lateral_cached_describe_{variant}_{mode_name}'):
                        continue
                    mode = f'force_{mode_name}_plan'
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
        if selected is None or selected.startswith('generator_cached_acl_'):
            forms = (
                ('lateral', 'lateral_acl',
                 'SELECT a.id,s.v FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) s(v)'),
                ('lateral_ordinality', 'lateral_ordinal_acl',
                 'SELECT a.id,s.v,s.n FROM business.items a CROSS JOIN LATERAL generate_series(1,a.id) WITH ORDINALITY s(v,n)'),
                ('layered', 'layered_series_acl',
                 'SELECT generate_series(1::bigint,generate_series(1,a.id)::bigint) FROM business.items a'),
                ('rows_from', 'rows_from_acl',
                 'SELECT a.id,s.x,s.y FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10::bigint,12)) s(x,y)'),
                ('rows_from_ordinality', 'rows_from_ordinal_acl',
                 'SELECT a.id,s.x,s.y,s.n FROM business.items a CROSS JOIN LATERAL ROWS FROM(generate_series(1,a.id),generate_series(10::bigint,12)) WITH ORDINALITY s(x,y,n)'),
            )
            signatures = (
                ('integer', 'integer,integer', forms),
                ('bigint', 'bigint,bigint', forms[3:] + forms[2:3]),
            )
            query('CREATE ROLE lemo_lateral_reader; GRANT USAGE ON SCHEMA business TO lemo_lateral_reader; GRANT SELECT ON business.items TO lemo_lateral_reader')
            prepared_lateral_acl = []
            try:
                query('SET ROLE lemo_lateral_reader')
                for variant, prepared, sql in forms:
                    if selected not in (None, f'generator_cached_acl_{variant}_integer', f'generator_cached_acl_{variant}_bigint'):
                        continue
                    query('PREPARE '+prepared+' AS '+sql)
                    prepared_lateral_acl.append(prepared)

                for signature_name, signature, signature_forms in signatures:
                    statements = [
                        prepared for variant, prepared, _ in signature_forms
                        if selected in (None, f'generator_cached_acl_{variant}_{signature_name}')
                    ]
                    if not statements:
                        continue
                    function = 'pg_catalog.generate_series('+signature+')'
                    query('RESET ROLE; REVOKE EXECUTE ON FUNCTION '+function+' FROM PUBLIC; SET ROLE lemo_lateral_reader')
                    for prepared in statements:
                        rows, errors, _, _ = client.query('EXECUTE '+prepared)
                        assert not rows and errors and errors[0]['C']=='42501', (prepared, rows, errors)
                    query('RESET ROLE; GRANT EXECUTE ON FUNCTION '+function+' TO PUBLIC')
            finally:
                query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer),pg_catalog.generate_series(bigint,bigint) TO PUBLIC')
                for prepared in prepared_lateral_acl:
                    query('DEALLOCATE '+prepared)
                query('DROP OWNED BY lemo_lateral_reader; DROP ROLE lemo_lateral_reader')
        if selected is None or selected in extension_rejection_cases:
            extension_evidence=[]
            for name,sql in probes:
                if selected not in (None, name):
                    continue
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
        if selected is None:
            assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='udf_calls'")==[[None]]
        if selected is None or selected.startswith('native_generator_and_recursive_oracle_'):
            native_probes=[]
            for case_id, (sql,wanted) in [
                ('native_generator_and_recursive_oracle_descending_table', ("SELECT * FROM generate_series(3,1,-1)",[(3,),(2,),(1,)])),
                ('native_generator_and_recursive_oracle_zero_step_scalar', ("SELECT generate_series(1,3,0)",[([],)])),
                ('native_generator_and_recursive_oracle_null_table', ("SELECT * FROM generate_series(NULL::BIGINT,3)",[])),
                ('native_generator_and_recursive_oracle_recursive_distinct', ("WITH RECURSIVE t(v) AS (VALUES (0) UNION SELECT v FROM t) SELECT * FROM t",[(0,)])),
            ]:
                if selected not in (None, case_id):
                    continue
                actual=db.execute(sql).fetchall();assert actual==wanted,(sql,actual,wanted)
                native_probes.append({'sql':sql,'rows':actual,'scope':'native DuckDB oracle only; no lemo support claim'})
            if selected in (None, 'native_generator_and_recursive_oracle_zero_step_table_error'):
                try:db.execute('SELECT * FROM generate_series(1,3,0)').fetchall()
                except duckdb.Error as error:native_probes.append({'sql':'SELECT * FROM generate_series(1,3,0)','error':str(error).splitlines()[0]})
                else:raise AssertionError('native table generator accepted zero step')
        if selected is None:
            (root/'extension-assessment.json').write_text(json.dumps({'extension_rejections':extension_evidence,'integer_series_results':supported,'lateral_series_normal_forms':[{'sql':sql,'derived':derived} for _, (sql, derived) in lateral_series_forms],'lateral_cached_describe_modes':['force_generic_plan','force_custom_plan'],'lateral_function_acl_checked':True,'rows_from_ordinal_descriptors':[{'sql':sql,'additional_generators':extra} for _, (sql,extra) in rows_from_ordinal_forms],'rows_from_normal_forms':[{'sql':sql,'derived':derived} for _, (sql,derived) in rows_from_forms],'rows_from_cached_modes':['force_generic_plan','force_custom_plan'],'rows_from_function_acl_checked':['integer,integer','bigint,bigint'],'scalar_series_descriptors':[sql for _, sql in scalar_series_descriptors],'arithmetic_series_descriptors':[sql for _, sql in arithmetic_series_descriptors],'layered_target_descriptors':[{'sql':sql,'additional_project_sets':layers} for _, (sql,layers) in layered_target_forms],'parallel_target_descriptors':[{'sql':sql,'additional_generators':extra,'phase':phase} for _, (sql,extra,phase) in parallel_target_forms],'ordinal_lateral_descriptors':[sql for _, sql in ordinal_lateral_forms],'ordinal_lateral_acl_checked':True,'native_probes':native_probes,'udf_results':udf_supported,'udf_rejections':rejected,'volatile_sequence_untouched':True,'workers':[worker_endpoint,peer_endpoint],'status':'bounded integer FROM/ordinality execution verified; other admission gaps retained'},indent=2)+'\n')
            print('PASS recursive CTE/SRF/UDF assessment: '+str(len(extension_evidence)+len(rejected))+' rejected shapes, '+str(len(supported))+' integer-series results, no volatile side effect',flush=True)
        else:
            print(f'PASS extension assessment: {selected}', flush=True)

    if args.subcase is not None:
        if args.subcase not in (
            'bernoulli_descriptor_zero_percent',
            'bernoulli_descriptor_qualified_full_seed',
            'bernoulli_descriptor_nested_fractional_seed',
            'bernoulli_descriptor_materialized_cte',
            'bernoulli_descriptor_empty_consumer',
            'prepared_sample',
            'integer_execution_target_list',
            'integer_execution_nested_extract',
            'integer_execution_cross_join',
            'integer_execution_with_ordinality',
            'row_dependent_descriptor_integer',
            'row_dependent_descriptor_bigint',
            'row_dependent_descriptor_coalesce',
            'row_dependent_descriptor_case_expression',
            'row_dependent_descriptor_grouped_target',
            'row_dependent_descriptor_sorted_slice',
            'row_dependent_descriptor_grouping_key',
            'row_dependent_descriptor_window_partition',
            'scalar_descriptor_coalesce',
            'scalar_descriptor_greatest',
            'scalar_descriptor_least',
            'scalar_descriptor_in_case',
            'scalar_descriptor_cast_text_to_integer',
            'scalar_descriptor_length_cast_bigint',
            'scalar_descriptor_absolute_constants',
            'scalar_descriptor_absolute_column',
            'scalar_descriptor_modulo',
            'scalar_descriptor_negation',
            'scalar_descriptor_length_column',
            'scalar_descriptor_nested_string_functions',
            'scalar_descriptor_like_case',
            'scalar_descriptor_cast_double_to_bigint',
            'scalar_descriptor_power_cast',
            'scalar_descriptor_nested_series',
            'scalar_descriptor_parallel_targets',
            'scalar_descriptor_null_argument',
            'scalar_descriptor_grouped_target',
            'scalar_descriptor_lateral_ordinality',
            'scalar_descriptor_rows_from_ordinality',
            'scalar_admission_subquery',
            'scalar_admission_aggregate',
            'scalar_admission_window',
            'scalar_admission_volatile',
            'scalar_admission_nested_volatile',
            'arithmetic_descriptor_integer_constants',
            'arithmetic_descriptor_bigint_constants',
            'arithmetic_descriptor_addition',
            'arithmetic_descriptor_subtraction',
            'arithmetic_descriptor_sorted_multiplication',
            'arithmetic_descriptor_grouped_addition',
            'arithmetic_descriptor_nested_parallel',
            'arithmetic_descriptor_null_addition',
            'arithmetic_descriptor_empty_overflow',
            'arithmetic_descriptor_lateral_ordinality',
            'arithmetic_descriptor_rows_from_ordinality',
            'lateral_normalization_absolute_bound',
            'lateral_normalization_arithmetic_bound',
            'lateral_normalization_explicit_correlation',
            'lateral_normalization_implicit_correlation',
            'lateral_normalization_left_join_predicate',
            'lateral_normalization_bigint_bound',
            'lateral_normalization_left_join_nullable_bound',
            'lateral_normalization_chained_correlation',
            'lateral_normalization_nested_capture',
            'lateral_normalization_constant_bound',
            'lateral_admission',
            'rows_from_descriptor_arithmetic_bounds',
            'rows_from_descriptor_constant_pair',
            'rows_from_descriptor_mixed_three_series',
            'rows_from_descriptor_explicit_correlation',
            'rows_from_descriptor_implicit_correlation',
            'rows_from_descriptor_left_join_predicate',
            'rows_from_descriptor_nullable_bound',
            'rows_from_descriptor_zero_step',
            'rows_from_descriptor_repeated_series',
            'rows_from_descriptor_nested_capture',
            'rows_from_admission_division_in_bound',
            'rows_from_admission_mixed_generator',
            'rows_from_admission_too_many_generators',
            'rows_from_cached_describe_uncorrelated_generic',
            'rows_from_cached_describe_uncorrelated_custom',
            'rows_from_cached_describe_lateral_generic',
            'rows_from_cached_describe_lateral_custom',
            'rows_from_ordinal_descriptor_constant_pair',
            'rows_from_ordinal_descriptor_filtered_three_series',
            'rows_from_ordinal_descriptor_null_and_reverse_bounds',
            'rows_from_ordinal_descriptor_zero_step',
            'rows_from_ordinal_descriptor_implicit_correlation',
            'rows_from_ordinal_descriptor_left_join_predicate',
            'rows_from_ordinal_descriptor_nullable_bound',
            'rows_from_ordinal_descriptor_repeated_series',
            'rows_from_ordinal_admission_nested_capture',
            'rows_from_ordinal_admission_mixed_generator',
            'rows_from_ordinal_admission_too_many_generators',
            'rows_from_ordinal_cached_describe_uncorrelated_generic',
            'rows_from_ordinal_cached_describe_uncorrelated_custom',
            'rows_from_ordinal_cached_describe_lateral_generic',
            'rows_from_ordinal_cached_describe_lateral_custom',
            'parallel_descriptor_three_series',
            'parallel_descriptor_sorted_slice',
            'parallel_descriptor_order_by_series',
            'parallel_descriptor_grouping_keys',
            'parallel_descriptor_window_partition',
            'parallel_descriptor_repeated_order_keys',
            'parallel_descriptor_zero_step',
            'parallel_descriptor_lateral_projection',
            'parallel_descriptor_repeated_targets',
            'layered_descriptor_nested_bound',
            'layered_descriptor_both_bounds',
            'layered_descriptor_parallel_series',
            'layered_descriptor_bigint_nested',
            'layered_descriptor_mixed_integer_cast',
            'layered_descriptor_limit_subquery',
            'layered_descriptor_sorted_slice',
            'layered_descriptor_order_by_series',
            'layered_descriptor_grouped_parallel',
            'layered_descriptor_grouped_layers',
            'layered_descriptor_having',
            'layered_descriptor_window_partition',
            'layered_descriptor_distinct_on',
            'layered_descriptor_null_bound',
            'layered_descriptor_empty_consumer',
            'layered_admission_division_in_bound',
            'layered_admission_from_nested_series',
            'layered_admission_nested_unnest',
            'parallel_cached_describe_generic',
            'parallel_cached_describe_custom',
            'layered_cached_describe_generic',
            'layered_cached_describe_custom',
            'ordinal_lateral_normalization_explicit',
            'ordinal_lateral_normalization_implicit',
            'ordinal_lateral_normalization_left_bigint',
            'ordinal_lateral_normalization_reverse_filtered',
            'ordinal_lateral_normalization_nullable',
            'ordinal_lateral_normalization_zero_step',
            'ordinal_lateral_normalization_empty_reverse',
            'ordinal_lateral_normalization_ancestor',
            'ordinal_lateral_normalization_deep_ancestor',
            'ordinal_lateral_normalization_two_ancestor_sources',
            'ordinal_lateral_normalization_ancestor_rows_from',
            'lateral_cached_describe_plain_generic',
            'lateral_cached_describe_plain_custom',
            'lateral_cached_describe_ordinality_generic',
            'lateral_cached_describe_ordinality_custom',
            'generator_cached_acl_lateral_integer',
            'generator_cached_acl_lateral_ordinality_integer',
            'generator_cached_acl_layered_integer',
            'generator_cached_acl_rows_from_integer',
            'generator_cached_acl_rows_from_ordinality_integer',
            'generator_cached_acl_layered_bigint',
            'generator_cached_acl_rows_from_bigint',
            'generator_cached_acl_rows_from_ordinality_bigint',
            'native_generator_and_recursive_oracle_descending_table',
            'native_generator_and_recursive_oracle_zero_step_scalar',
            'native_generator_and_recursive_oracle_null_table',
            'native_generator_and_recursive_oracle_recursive_distinct',
            'native_generator_and_recursive_oracle_zero_step_table_error',
            *extension_rejection_cases,
        ):
            raise ValueError(f'Unknown extension assessment case: {args.subcase}')
        check_extension_assessment(args.subcase)
        return
    return check_extension_assessment

def run_filtered_window_aggregate(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'ntile_null_or_late_zero', 'ntile_uses_first_bucket', 'sum_finite_prefix', 'count_finite_prefix',
        'sum_with_filter', 'exclude_current_row', 'ntile_demands_skipped_row', 'sum_current_row_error',
        'full_frame_demands_tail_error',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('ntile_null_or_late_zero', 'SELECT id,v FROM (SELECT id,NTILE(CASE WHEN id=22 THEN 0 ELSE CAST(NULL AS INTEGER) END) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2'),
        ('ntile_uses_first_bucket', 'SELECT id,v FROM (SELECT id,NTILE(CASE WHEN id=0 THEN 2 ELSE CAST(100.0/(id-id) AS INTEGER) END) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2 OFFSET 1'),
        ('sum_finite_prefix', 'SELECT id,v FROM (SELECT id,SUM(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2'),
        ('count_finite_prefix', 'SELECT id,v FROM (SELECT id,COUNT(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2 OFFSET 1'),
        ('sum_with_filter', 'SELECT id,v FROM (SELECT id,SUM(CAST(100.0/(22-id) AS INTEGER)) FILTER(WHERE active) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2'),
        ('exclude_current_row', 'SELECT id,v FROM (SELECT id,COUNT(MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    failures=[]
    for case_id, (sql, state) in (
        ('ntile_demands_skipped_row', ('SELECT id,v FROM (SELECT id,NTILE(CASE WHEN id=0 THEN 0 ELSE 2 END) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1','22014')),
        ('sum_current_row_error', ('SELECT id,v FROM (SELECT id,SUM(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1','22012')),
        ('full_frame_demands_tail_error', ('SELECT id,v FROM (SELECT id,SUM(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1','22012')),
    ):
        if args.subcase not in (None, case_id):
            continue
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and pg_errors and pg_errors[0]['C']==state,(sql,rows,errors,expected,pg_errors)
        failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
    (root/'filtered-window-aggregate-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
    print('PASS filtered NTILE and aggregate '+str(len(evidence))+' native results and retained PG checks and '+str(len(failures))+' errors',flush=True);return

def run_filtered_window_prefix(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'lag', 'lead', 'first_value', 'last_value',
        'nth_value', 'compound_filter', 'lag_null_offset', 'large_series_slice',
        'skipped_input_still_demands_offset', 'longer_prefix_demands_tail_offset', 'output_dependent_filter_gate',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('lag', 'SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1'),
        ('lead', 'SELECT id,v FROM (SELECT id,LEAD(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2 OFFSET 1'),
        ('first_value', 'SELECT id,v FROM (SELECT id,FIRST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) s WHERE id>=2 ORDER BY id LIMIT 2'),
        ('last_value', 'SELECT id,v FROM (SELECT id,LAST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=2 ORDER BY id LIMIT 2 OFFSET 1'),
        ('nth_value', 'SELECT id,v FROM (SELECT id,NTH_VALUE(id,CASE WHEN id=22 THEN 0 ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) s WHERE id>=2 ORDER BY id LIMIT 2'),
        ('compound_filter', 'SELECT id,v FROM (SELECT id,active,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE active AND id>=1 ORDER BY id LIMIT 2'),
        ('lag_null_offset', 'SELECT id,v FROM (SELECT id,LAG(id,CASE WHEN id=0 THEN NULL ELSE CAST(0.0/(22-id) AS INTEGER) END,MOD(id,0)) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 2'),
        ('large_series_slice', 'SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(5999-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM generate_series(0,5999) t(id)) s WHERE id>=2048 ORDER BY id LIMIT 2 OFFSET 1'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    failures=[]
    for case_id, (denominator, limit) in (
        ('skipped_input_still_demands_offset', ('id',1)),
        ('longer_prefix_demands_tail_offset', ('22-id',22)),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql='SELECT id,v FROM (SELECT id,LAG(id,CAST(100.0/('+denominator+') AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT '+str(limit)
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and pg_errors and pg_errors[0]['C']=='22012',(sql,rows,errors,expected,pg_errors)
        failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
    if args.subcase in (None, 'output_dependent_filter_gate'):
        sql='SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE v>=1 ORDER BY id LIMIT 1'
        check(sql)
    (root/'filtered-window-prefix-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'output_dependent_filter_gate':sql if args.subcase in (None, 'output_dependent_filter_gate') else None},indent=2)+'\n')
    print('PASS filtered window prefix '+str(len(evidence))+' native results and retained PG checks, two errors and output-dependent gate',flush=True);return

def run_grouped_distinct(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'scalar_ascending', 'scalar_descending', 'group_key_projection', 'grouped_count_having',
        'rollup_scalar', 'materialized_rhs', 'grouped_cardinality_error', 'in',
        'not_in', 'less_any', 'greater_equal_all',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    rhs='(VALUES (1,1,1,7),(1,1,1,8),(1,1,2,9),(2,1,1,NULL::integer),(2,1,1,NULL::integer),(3,1,1,7),(3,2,1,8)) b(k,g,h,v)'
    lhs='(VALUES (1),(2),(4),(NULL::integer)) a(k)'
    for case_id, order in (
        ('scalar_ascending', 'ASC'),
        ('scalar_descending', 'DESC'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,COUNT(*) {order},b.h) FROM {lhs} ORDER BY a.k NULLS FIRST')
    lhs='(VALUES (1,8),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
    for case_id, operation in (
        ('in', 'IN'),
        ('not_in', 'NOT IN'),
        ('less_any', '< ANY'),
        ('greater_equal_all', '>= ALL'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,a.v {operation}(SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h HAVING COUNT(*)>0 ORDER BY b.g,COUNT(*) DESC,b.h) FROM {lhs} ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    lhs='(VALUES (1),(2),(4),(NULL::integer)) a(k)'
    if args.subcase in (None, 'group_key_projection'):
        check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) b.h FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,b.h DESC) FROM {lhs} ORDER BY a.k NULLS FIRST')
    if args.subcase in (None, 'grouped_count_having'):
        check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) COUNT(*) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h HAVING COUNT(*)>1 ORDER BY b.g,b.h) FROM {lhs} ORDER BY a.k NULLS FIRST')
    if args.subcase in (None, 'rollup_scalar'):
        check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,COUNT(*) DESC,b.h) FROM {lhs} GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k NULLS FIRST')
    if args.subcase in (None, 'materialized_rhs'):
        check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,(SELECT DISTINCT ON(b.g) MAX(b.v) FROM rhs b WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,COUNT(*) DESC,b.h) FROM {lhs} ORDER BY a.k NULLS FIRST')
    cardinality_sql = None
    if args.subcase in (None, 'grouped_cardinality_error'):
        sql=f'SELECT (SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.h ORDER BY b.g,b.h) FROM (VALUES (1),(3)) a(k) ORDER BY a.k'
        rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
        assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,pg_errors)
        cardinality_sql = sql
    (root/'grouped-distinct-acceptance.json').write_text(json.dumps({'queries':evidence,'cardinality_error':cardinality_sql},indent=2)+'\n')
    print('PASS grouped DISTINCT ON '+str(len(evidence))+' PG results and cardinality error',flush=True);return

def run_grouped_nested_cardinality(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'grouped_count', 'rollup', 'nested_empty_results', 'prefix_skips_error',
        'nullable_values', 'grouped_having', 'prefix_demands_cardinality',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('grouped_count', 'SELECT a.id,COUNT(*),(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id'),
        ('rollup', 'SELECT a.id,GROUPING(a.id),(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
        ('nested_empty_results', 'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id AND b.id<3) FROM business.items a GROUP BY a.id ORDER BY a.id'),
        ('prefix_skips_error', 'SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id LIMIT 1'),
        ('nullable_values', 'SELECT a.k,COUNT(*),(SELECT (SELECT c.v FROM (VALUES (1,CAST(NULL AS INTEGER)),(2,7)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2)) b(k) WHERE b.k=a.k) FROM (VALUES (1),(1),(2),(3),(CAST(NULL AS INTEGER))) a(k) GROUP BY a.k ORDER BY a.k NULLS FIRST'),
        ('grouped_having', 'SELECT a.id,COUNT(*) FROM business.items a GROUP BY a.id HAVING (SELECT (SELECT c.amount FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id)>10 ORDER BY a.id'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    if args.subcase in (None, 'prefix_demands_cardinality'):
        sql='SELECT a.id,(SELECT (SELECT c.amount FROM business.items c WHERE c.active=b.active) FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id LIMIT 2'
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
    (root/'grouped-nested-cardinality-acceptance.json').write_text(json.dumps({'queries':evidence,'error':{'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']} if args.subcase in (None, 'prefix_demands_cardinality') else None},indent=2)+'\n')
    print('PASS grouped nested scalar '+str(len(evidence))+' native results and retained PG checks and cardinality error',flush=True);return

def run_grouped_quantified(*, args, check, client, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'equal_any', 'not_equal_any', 'less_any', 'greater_equal_all',
        'equal_all', 'not_equal_all', 'with_null_candidates', 'having_count_greater_than_one',
        'compound_group_count', 'rollup_outer_count', 'filter_by_membership', 'multi_key_count',
        'rollup_coalesced_key', 'text_max', 'decimal38_max', 'outer_filter_and_aggregate_operand',
        'non_equality_gate', 'rounding_cast_gate',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, operation in (
        ('equal_any', '=ANY'),
        ('not_equal_any', '<>ANY'),
        ('less_any', '<ANY'),
        ('greater_equal_all', '>=ALL'),
        ('equal_all', '=ALL'),
        ('not_equal_all', '<>ALL'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.id,a.id '+operation+'(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active GROUP BY b.label) FROM business.items a ORDER BY a.id')
    right='(VALUES (1,1,1),(1,1,1),(1,2,3),(1,3,CAST(NULL AS INTEGER)),(2,1,CAST(NULL AS INTEGER)),(2,1,CAST(NULL AS INTEGER)),(9,1,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1,1)) b(k,g,v)'
    left='(VALUES (1,1),(1,2),(2,2),(3,3),(3,CAST(NULL AS INTEGER)),(CAST(NULL AS INTEGER),1)) a(k,v)'
    for case_id, having in (
        ('with_null_candidates', ''),
        ('having_count_greater_than_one', ' HAVING COUNT(*)>1'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.k,a.v,a.v=ANY(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g'+having+'),a.v<ALL(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g'+having+') FROM '+left+' ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'compound_group_count'):
        check('SELECT a.id,a.id=ANY(SELECT COUNT(*) FROM business.items b WHERE b.active=a.active GROUP BY b.active,b.label) FROM business.items a ORDER BY a.id')
    if args.subcase in (None, 'rollup_outer_count'):
        check('SELECT a.active,GROUPING(a.active),COUNT(*),1=ANY(SELECT COUNT(*) FROM business.items b WHERE b.active=a.active GROUP BY b.label),1=ALL(SELECT COUNT(*) FROM business.items b WHERE b.active=a.active GROUP BY b.label) FROM business.items a GROUP BY ROLLUP(a.active) ORDER BY GROUPING(a.active),a.active NULLS FIRST')
    if args.subcase in (None, 'filter_by_membership'):
        check('SELECT a.id FROM business.items a WHERE a.id IN(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active GROUP BY b.label) ORDER BY a.id')
    if args.subcase in (None, 'multi_key_count'):
        check('SELECT a.k,a.g,1=ANY(SELECT COUNT(*) FROM '+right+' WHERE b.k=a.k AND b.g=a.g GROUP BY b.v) FROM (VALUES (1,1),(1,2),(1,3),(2,1),(3,1),(CAST(NULL AS INTEGER),1)) a(k,g) ORDER BY a.k NULLS FIRST,a.g')
    if args.subcase in (None, 'rollup_coalesced_key'):
        check('SELECT a.k,GROUPING(a.k),2=ANY(SELECT COUNT(*) FROM (VALUES (CAST(NULL AS INTEGER),1),(0,1),(1,1)) b(k,g) WHERE COALESCE(b.k,0)=COALESCE(a.k,0) GROUP BY b.g) FROM (VALUES (1),(CAST(NULL AS INTEGER))) a(k) GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k NULLS FIRST')
    if args.subcase in (None, 'text_max'):
        check("SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,'alpha'::text),(1,2,NULL::text),(2,1,NULL::text)) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,'alpha'::text),(1,'beta'::text),(2,NULL::text),(3,NULL::text)) a(k,v) ORDER BY a.k,a.v NULLS FIRST")
    if args.subcase in (None, 'decimal38_max'):
        check("SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,9999999999999999999999999999.9999999999::numeric(38,10)),(1,2,NULL::numeric(38,10)),(2,1,NULL::numeric(38,10))) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,9999999999999999999999999999.9999999999::numeric(38,10)),(1,9999999999999999999999999999.9999999990::numeric(38,10)),(2,NULL::numeric(38,10)),(3,NULL::numeric(38,10))) a(k,v) ORDER BY a.k,a.v NULLS FIRST")
    if args.subcase in (None, 'outer_filter_and_aggregate_operand'):
        check('SELECT a.active,COUNT(*) FILTER(WHERE a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.active=a.active GROUP BY b.label)),COUNT(*)=ANY(SELECT b.id FROM business.items b WHERE b.id<5) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST')
    non_equality = None
    if args.subcase in (None, 'non_equality_gate'):
        sql='SELECT a.id,a.id=ANY(SELECT MAX(b.id) FROM business.items b WHERE b.id<a.id GROUP BY b.label) FROM business.items a ORDER BY a.id'
        check(sql)
        non_equality=sql
    if args.subcase in (None, 'rounding_cast_gate'):
        sql='SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,1.25::numeric(2,1))) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,1.0::numeric(2,1)),(2,1.0::numeric(2,1))) a(k,v)'
        check(sql)
    (root/'grouped-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'non_equality_gate':non_equality,'rounding_cast_gate':sql if args.subcase in (None, 'rounding_cast_gate') else None},indent=2)+'\n')
    print('PASS grouped quantified '+str(len(evidence))+' native results and retained PG checks and native reference boundaries',flush=True);return

GROUPING_SERIES_CASES = (
    'series_rollup',
    'series_cube',
    'series_empty_rollup',
    'series_duplicate_grouping_sets',
    'series_having_rollup',
)

GROUPING_SERIES_QUERIES = (
    'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST,value',
    'SELECT active,label,GROUPING(active,label),COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<4 GROUP BY CUBE(active,label) ORDER BY GROUPING(active,label),active NULLS FIRST,label NULLS FIRST,value',
    'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<0 GROUP BY ROLLUP(active) ORDER BY GROUPING(active),active NULLS FIRST,value',
    'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items GROUP BY GROUPING SETS ((active),(active),()) ORDER BY GROUPING(active),active NULLS FIRST,value',
    'SELECT active,GROUPING(active),COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<3 GROUP BY ROLLUP(active) HAVING GROUPING(active)=1 OR COUNT(*)>1 ORDER BY GROUPING(active),active NULLS FIRST,value',
)

def run_grouping_series(*, args, check, evidence, literal, query, root):
    if args.subcase is not None and args.subcase not in GROUPING_SERIES_CASES:
        raise ValueError(f'unknown grouping-series subcase: {args.subcase}')
    for case_id, sql in zip(GROUPING_SERIES_CASES, GROUPING_SERIES_QUERIES, strict=True):
        if args.subcase not in (None, case_id):
            continue
        if case_id == 'series_rollup':
            (root/'grouping-series.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        check(sql)
    (root/'grouping-series-acceptance.json').write_text(json.dumps({'queries':evidence},indent=2)+'\n')
    print('PASS grouping series seeds',flush=True);return

def run_implicit_partition_prefix(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'lag_offset', 'ntile_bucket', 'sum_prefix', 'filtered_lag_offset',
        'filtered_count', 'first_value', 'mixed_full_count_and_lag', 'ntile_compound_partition',
        'lag_division_error', 'invalid_ntile_and_recovery', 'incompatible_partition_order_gate',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('lag_offset', 'SELECT active,id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 1'),
        ('ntile_bucket', 'SELECT active,id,NTILE(CASE WHEN id=22 THEN 0 ELSE 2 END) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 2'),
        ('sum_prefix', 'SELECT active,id,SUM(CAST(100.0/(22-id) AS INTEGER)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY active NULLS LAST,id LIMIT 10'),
        ('filtered_lag_offset', 'SELECT active,id,v FROM (SELECT active,id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) v FROM business.items) s WHERE id>=3 ORDER BY active NULLS LAST,id LIMIT 2 OFFSET 1'),
        ('filtered_count', 'SELECT active,id,v FROM (SELECT active,id,COUNT(CAST(100.0/(22-id) AS INTEGER)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) v FROM business.items) s WHERE id>=3 ORDER BY active NULLS LAST,id LIMIT 10'),
        ('first_value', 'SELECT active,id,FIRST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY active NULLS LAST,id LIMIT 2'),
        ('mixed_full_count_and_lag', 'SELECT active,id,COUNT(*) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 2'),
        ('ntile_compound_partition', 'SELECT active,label,id,NTILE(CASE WHEN id=22 THEN 0 ELSE 2 END) OVER(PARTITION BY active,label ORDER BY id) FROM business.items ORDER BY active NULLS LAST,label NULLS LAST,id LIMIT 2'),
    ):
        if args.subcase not in (None, case_id):
            continue
        if args.case=='implicit-partition-prefix':sql=sql.replace(' ORDER BY active NULLS LAST,id LIMIT',' LIMIT').replace(' ORDER BY active NULLS LAST,label NULLS LAST,id LIMIT',' LIMIT')
        check(sql)
    failures=[]
    for case_id, (sql, state) in (
        ('lag_division_error', ('SELECT active,id,LAG(id,CAST(100.0/(id-1) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 1','22012')),
        ('invalid_ntile_and_recovery', ('SELECT active,id,NTILE(CASE WHEN id=1 THEN 0 ELSE 2 END) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS LAST,id LIMIT 1','22014')),
    ):
        if args.subcase not in (None, case_id):
            continue
        if args.case=='implicit-partition-prefix':sql=sql.replace(' ORDER BY active NULLS LAST,id LIMIT',' LIMIT')
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and pg_errors and pg_errors[0]['C']==state,(sql,rows,errors,expected,pg_errors)
        failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
        if state == '22014':
            recovery_sql = sql.replace('THEN 0 ELSE 2', 'THEN 1 ELSE 2')
            assert recovery_sql != sql
            if args.case=='implicit-partition-prefix':
                check(recovery_sql.removesuffix(' LIMIT 1'),ordered=False)
            else:
                check(recovery_sql)
    if args.subcase in (None, 'incompatible_partition_order_gate'):
        sql='SELECT active,id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS FIRST,id LIMIT 1'
        check(sql)
    (root/(args.case+'-acceptance.json')).write_text(json.dumps({'queries':evidence,'errors':failures,'different_partition_order_gate':sql if args.subcase in (None, 'incompatible_partition_order_gate') else None},indent=2)+'\n')
    print('PASS partition window prefix '+str(len(evidence))+' native results and retained PG checks, two errors and incompatible order gate',flush=True);return

def run_join_using(*, args, client, db, failed, peer_endpoint, query, root, worker_endpoint):
    if args.subcase is not None and args.subcase not in (
        'inner_single_key', 'inner_compound_key', 'inner_natural', 'inner_qualified_keys',
        'inner_joined_alias', 'inner_empty_left', 'inner_empty_right', 'left_single_key',
        'left_compound_key', 'left_natural', 'left_qualified_keys', 'left_joined_alias',
        'left_empty_left', 'left_empty_right', 'right_single_key', 'right_compound_key',
        'right_natural', 'right_qualified_keys', 'right_joined_alias', 'right_empty_left',
        'right_empty_right', 'full_single_key', 'full_compound_key', 'full_natural',
        'full_qualified_keys', 'full_joined_alias', 'full_empty_left', 'full_empty_right',
        'full_join_duplicate_and_unmatched_row_bag', 'all_columns_using', 'natural_self_join', 'natural_no_shared_columns',
        'natural_full_join_no_shared_columns_with_empty_rhs', 'three_way_full_join', 'aliased_full_join_as_input', 'three_way_derived_key',
        'sliced_join', 'grouped_join', 'materialized_join_reference', 'window_over_join',
        'decimal_key_coercion', 'division_key', 'grouped_inputs', 'aggregated_key',
        'mixed_integer_and_derived_key', 'both_inputs_empty', 'using_alias_on_merged_key', 'describe_compound_key',
        'describe_division_key', 'describe_aggregate_key', 'prepared_threshold_and_null', 'merged_key_acl_and_cached_revoke',
        'missing_using_column', 'duplicate_using_column', 'ambiguous_input_column',
    ):
        raise ValueError(f'unknown join-using subcase: {args.subcase}')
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
        using_queries.extend((
            (join.lower() + '_single_key', 'SELECT * FROM business.using_left a '+join+' JOIN business.using_right b USING(k)'),
            (join.lower() + '_compound_key', 'SELECT * FROM business.using_left a '+join+' JOIN business.using_right b USING(tag,k)'),
            (join.lower() + '_natural', 'SELECT * FROM business.using_left a NATURAL '+join+' JOIN business.using_right b'),
            (join.lower() + '_qualified_keys', 'SELECT k,a.k AS left_key,b.k AS right_key,l,r FROM business.using_left a '+join+' JOIN business.using_right b USING(k)'),
            (join.lower() + '_joined_alias', 'SELECT * FROM (business.using_left '+join+' JOIN business.using_right USING(k)) AS joined'),
            (join.lower() + '_empty_left', 'SELECT * FROM (SELECT * FROM business.using_left WHERE false) a '+join+' JOIN business.using_right b USING(k)'),
            (join.lower() + '_empty_right', 'SELECT * FROM business.using_left a '+join+' JOIN (SELECT * FROM business.using_right WHERE false) b USING(k)'),
        ))
    using_queries.extend((
        ('all_columns_using', 'SELECT * FROM business.using_left a JOIN business.using_left b USING(k,tag,l)'),
        ('natural_self_join', 'SELECT * FROM business.using_left a NATURAL FULL JOIN business.using_left b'),
        ('natural_no_shared_columns', 'SELECT * FROM business.using_left a NATURAL JOIN (SELECT k AS other,x FROM business.using_third) b'),
        ('natural_full_join_no_shared_columns_with_empty_rhs', 'SELECT * FROM business.using_left a NATURAL FULL JOIN (SELECT k AS other,x FROM business.using_third WHERE false) b'),
        ('three_way_full_join', 'SELECT * FROM business.using_left a FULL JOIN business.using_right b USING(k) FULL JOIN business.using_third c USING(k)'),
        ('aliased_full_join_as_input', 'SELECT j.k,t.x,j.l,j.r FROM business.using_third t LEFT JOIN (business.using_left a FULL JOIN business.using_right b USING(k)) j ON t.k=j.k'),
        ('three_way_derived_key', 'SELECT * FROM (SELECT k/2 AS k,l FROM business.using_left) a FULL JOIN (SELECT k/2 AS k,r FROM business.using_right) b USING(k) FULL JOIN business.using_third c USING(k)'),
        ('sliced_join', 'SELECT k,l,r FROM (SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) ORDER BY k NULLS LAST,l,r LIMIT 5) s ORDER BY k NULLS LAST,l,r'),
        ('grouped_join', 'SELECT k,COUNT(*) AS n,SUM(l) AS total FROM business.using_left a FULL JOIN business.using_right b USING(k) GROUP BY k HAVING COUNT(*)>1'),
        ('materialized_join_reference', 'WITH j AS MATERIALIZED (SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k)) SELECT a.k,a.l,b.r FROM j a JOIN j b USING(k)'),
        ('window_over_join', 'SELECT k,ROW_NUMBER() OVER(PARTITION BY k ORDER BY l,r) AS n FROM business.using_left a FULL JOIN business.using_right b USING(k)'),
        ('decimal_key_coercion', 'SELECT * FROM (SELECT CAST(k AS DECIMAL(12,2)) AS k,l FROM business.using_left) a FULL JOIN (SELECT CAST(k AS DECIMAL(15,3)) AS k,r FROM business.using_right) b USING(k)'),
        ('division_key', 'SELECT * FROM (SELECT k/2 AS k,l FROM business.using_left) a FULL JOIN (SELECT k/2 AS k,r FROM business.using_right) b USING(k)'),
        ('grouped_inputs', 'SELECT * FROM (SELECT k,AVG(l) AS v FROM business.using_left GROUP BY k) a FULL JOIN (SELECT k,AVG(r) AS v FROM business.using_right GROUP BY k) b USING(k)'),
        ('aggregated_key', 'SELECT * FROM (SELECT AVG(l) AS k FROM business.using_left GROUP BY k) a FULL JOIN (SELECT r/10 AS k FROM business.using_right) b USING(k)'),
        ('mixed_integer_and_derived_key', 'SELECT * FROM (SELECT CAST(k/2 AS BIGINT) AS k,l FROM business.using_left) a FULL JOIN business.using_right b USING(k)'),
        ('both_inputs_empty', 'SELECT * FROM (SELECT k,l FROM business.using_left WHERE false) a FULL JOIN (SELECT k,r FROM business.using_right WHERE false) b USING(k)'),
    ))
    for case_id, sql in using_queries:
        if args.subcase in (None, case_id):
            check_using(sql)
    if args.subcase in (None, 'using_alias_on_merged_key'):
        check_using('SELECT keys.k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) AS keys',
                    'SELECT k,l,r FROM using_left a FULL JOIN using_right b USING(k)')
    # Describe must agree before execution, including merged key coercions.
    schema_evidence=[]
    for index, (case_id, sql) in enumerate((
        ('describe_compound_key', 'SELECT * FROM business.using_left a FULL JOIN business.using_right b USING(tag,k)'),
        ('describe_division_key', 'SELECT * FROM (SELECT k/2 AS k,l FROM business.using_left) a FULL JOIN business.using_right b USING(k)'),
        ('describe_aggregate_key', 'SELECT * FROM (SELECT AVG(l) AS k FROM business.using_left GROUP BY k) a FULL JOIN business.using_right b USING(k)'),
    )):
        if args.subcase not in (None, case_id):
            continue
        _,errors,desc,_=client.query(sql);assert not errors,(sql,errors);fields=using_fields(desc)
        assert next(oid for name,oid,_ in fields if name=='k')==(20 if index==0 else 701),(sql,fields)
        statement=('using_schema'+str(index)).encode();portal=('using_portal'+str(index)).encode()
        client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);assert using_fields(desc)==fields,(sql,using_fields(desc),fields)
        client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);assert using_fields(desc)==fields,(sql,using_fields(desc),fields)
        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
        schema_evidence.append({'sql':sql,'fields':fields})
    if args.subcase in (None, 'full_join_duplicate_and_unmatched_row_bag'):
        # An independent bag checks unmatched keys, input NULLs and 2x2 duplicates.
        assert Counter(map(tuple,query('SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k)')))==Counter([
            ('1','10','100'),('1','10','100'),('1','10','101'),('1','10','101'),('2','20','200'),
            (None,'30',None),(None,None,'300'),('3',None,'300'),('4','40',None),('6','60','600')])
    if args.subcase in (None, 'missing_using_column'):
        failed('SELECT * FROM business.using_left a JOIN business.using_right b USING(missing)','42703')
    if args.subcase in (None, 'duplicate_using_column'):
        failed('SELECT * FROM business.using_left a JOIN business.using_right b USING(k,k)','42701')
    if args.subcase in (None, 'ambiguous_input_column'):
        failed('SELECT * FROM (SELECT k,k FROM business.using_left) a JOIN business.using_right b USING(k)','42702')
    if args.subcase in (None, 'prepared_threshold_and_null'):
        query('PREPARE using_parameter(integer) AS SELECT k,l,r FROM business.using_left a FULL JOIN business.using_right b USING(k) WHERE k>=$1')
        check_using('EXECUTE using_parameter(3)','SELECT k,l,r FROM using_left a FULL JOIN using_right b USING(k) WHERE k>=3')
        check_using('EXECUTE using_parameter(NULL)','SELECT k,l,r FROM using_left a FULL JOIN using_right b USING(k) WHERE k>=NULL')
        query('DEALLOCATE using_parameter')
    if args.subcase in (None, 'merged_key_acl_and_cached_revoke'):
        query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(k) ON business.using_left,business.using_right TO lemo_reader')
        query('SET ROLE lemo_reader')
        check_using('SELECT k FROM business.using_left a FULL JOIN business.using_right b USING(k)')
        failed('SELECT k,l FROM business.using_left a FULL JOIN business.using_right b USING(k)','42501')
        query('PREPARE using_acl AS SELECT k FROM business.using_left a NATURAL JOIN (SELECT k FROM business.using_right) b')
        query('RESET ROLE; REVOKE SELECT(k) ON business.using_right FROM lemo_reader; SET ROLE lemo_reader')
        failed('EXECUTE using_acl','42501')
        query('DEALLOCATE using_acl; RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    (root/'join-using-acceptance.json').write_text(json.dumps({'checks':evidence,'describe_checks':schema_evidence,'column_acl_and_cached_revoke':args.subcase in (None, 'merged_key_acl_and_cached_revoke'),'independent_full_join_bag':args.subcase in (None, 'full_join_duplicate_and_unmatched_row_bag'),'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')
    print('PASS resident JOIN USING/NATURAL: '+str(len(evidence))+' SQL comparisons, labels/types, NULLs, duplicates, aliases, nesting and parameters',flush=True)
    return

def run_mixed_distinct(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'smallint_integer_scalar', 'smallint_integer_membership', 'integer_smallint_scalar', 'integer_smallint_membership',
        'integer_bigint_scalar', 'integer_bigint_membership', 'bigint_integer_scalar', 'bigint_integer_membership',
        'numeric_bigint_scalar', 'numeric_bigint_membership', 'bigint_numeric_scalar', 'bigint_numeric_membership',
        'bigint_min_decimal_scalar', 'bigint_min_decimal_any', 'smallint_min', 'smallint_max',
        'integer_min', 'integer_max', 'narrowing_key_gate', 'smallint_overflow',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, (inner, outer) in (
        ('smallint_integer', ('smallint','integer')),
        ('integer_smallint', ('integer','smallint')),
        ('integer_bigint', ('integer','bigint')),
        ('bigint_integer', ('bigint','integer')),
        ('numeric_bigint', ('numeric(38,2)','bigint')),
        ('bigint_numeric', ('bigint','numeric(38,2)')),
    ):
        rhs=f'(VALUES (1::{inner},1,7,1),(1::{inner},1,8,2),(2::{inner},1,NULL::integer,1)) b(k,g,v,s)'
        lhs=f'(VALUES (1::{outer}),(2::{outer}),(3::{outer}),(NULL::{outer})) a(k)'
        if args.subcase in (None, case_id + '_scalar'):
            check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k NULLS FIRST')
        if args.subcase in (None, case_id + '_membership'):
            check(f'SELECT a.k,7 IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE a.k=b.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k NULLS FIRST')
    rhs="(VALUES ('-9223372036854775808'::bigint,1,7,1),('-9223372036854775808'::bigint,1,8,2),('-9223372036854775807'::bigint,1,9,1)) b(k,g,v,s)"
    lhs='(VALUES (-9223372036854775808.00::numeric(38,2)),(-9223372036854775807.00::numeric(38,2)),(-9223372036854775807.01::numeric(38,2))) a(k)'
    if args.subcase in (None, 'bigint_min_decimal_scalar'):
        check(f'SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k')
    if args.subcase in (None, 'bigint_min_decimal_any'):
        check(f'SELECT a.k,8=ANY(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE a.k=b.k ORDER BY b.g,b.s DESC) FROM {lhs} ORDER BY a.k')
    for case_id, (value, kind) in (
        ('smallint_min', ('-32768','smallint')),
        ('smallint_max', ('32767','smallint')),
        ('integer_min', ('-2147483648','integer')),
        ('integer_max', ('2147483647','integer')),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f"SELECT a.k,(SELECT DISTINCT ON(b.g) b.v FROM (VALUES (CAST('{value}'::bigint AS {kind}),1,7,1),(CAST('{value}'::bigint AS {kind}),1,8,2)) b(k,g,v,s) WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM (VALUES ('{value}'::bigint),(NULL::bigint)) a(k) ORDER BY a.k NULLS FIRST")
    gates=[]
    for case_id, (sql, code) in (
        ('narrowing_key_gate', ('SELECT (SELECT DISTINCT ON(b.g) b.v FROM (VALUES (2147483648::bigint,1,7),(2::bigint,1,8)) b(k,g,v) WHERE b.k::integer=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k)','0A000')),
        ('smallint_overflow', ('SELECT (SELECT DISTINCT ON(b.g) b.v FROM (VALUES (32768::smallint,1,7),(2::smallint,1,8)) b(k,g,v) WHERE b.k=a.k ORDER BY b.g) FROM (VALUES (1),(2)) a(k)','22003')),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql,error_state='42000' if case_id=='smallint_overflow' else 'XX000')
        if code=='22003':
            _,pg_errors,_,_=oracle_client.query(sql);assert pg_errors and pg_errors[0]['C']==code,(sql,pg_errors)
        gates.append({'sql':sql,'oracle':'DuckDB 2.0.0','error_stage':'inline table analysis' if case_id=='smallint_overflow' else 'native execution'})
    (root/'mixed-distinct-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
    print('PASS mixed DISTINCT ON '+str(len(evidence))+' native results and retained PG checks and '+str(len(gates))+' narrowing/error boundaries',flush=True);return

def run_mixed_numeric_quantified(*, args, check, client, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'equal_any', 'less_any', 'greater_equal_all', 'not_equal_all',
        'global_max_any', 'integer_in_decimal', 'grouped_outer_operand', 'scalar_decimal_key_coercion',
        'smallint_min_decimal', 'bigint_min_decimal', 'nullable_group_key', 'constant_group_nonempty',
        'constant_group_empty', 'narrowing_key_gate',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    right='(VALUES (1,1,1.5::numeric(20,2)),(1,2,NULL::numeric(20,2)),(2,1,2.0::numeric(20,2))) b(k,g,v)'
    left='(VALUES (1,1),(1,2),(2,2),(3,3),(3,CAST(NULL AS INTEGER))) a(k,v)'
    for case_id, operation in (
        ('equal_any', '=ANY'),
        ('less_any', '<ANY'),
        ('greater_equal_all', '>=ALL'),
        ('not_equal_all', '<>ALL'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.k,a.v,a.v '+operation+'(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g) FROM '+left+' ORDER BY a.k,a.v NULLS FIRST')
    if args.subcase in (None, 'global_max_any'):
        check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k) FROM '+left+' ORDER BY a.k,a.v NULLS FIRST')
    if args.subcase in (None, 'integer_in_decimal'):
        check('SELECT a.k,a.v IN(SELECT b.v FROM '+right+' WHERE b.k=a.k) FROM '+left+' ORDER BY a.k,a.v NULLS FIRST')
    if args.subcase in (None, 'grouped_outer_operand'):
        check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM '+right+' WHERE b.k=a.k GROUP BY b.g) FROM '+left+' GROUP BY a.k,a.v ORDER BY a.k,a.v NULLS FIRST')
    if args.subcase in (None, 'scalar_decimal_key_coercion'):
        check('SELECT a.k,(SELECT MAX(b.v) FROM (VALUES (1::numeric(20,2),1.5::numeric(20,2)),(2::numeric(20,2),2.0::numeric(20,2))) b(k,v) WHERE b.k=a.k) FROM (VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k) ORDER BY a.k NULLS FIRST')
    for case_id, (kind, edge) in (
        ('smallint_min_decimal', ('smallint',-32768)),
        ('bigint_min_decimal', ('bigint',-9223372036854775808)),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT a.k,a.v=ANY(SELECT MAX(b.v) FROM (VALUES (1,1,CAST('+str(edge)+'.00 AS numeric(38,2))),(1,2,NULL::numeric(38,2))) b(k,g,v) WHERE b.k=a.k GROUP BY b.g) FROM (VALUES (1,CAST('+str(edge)+' AS '+kind+')),(1,CAST('+str(edge+1)+' AS '+kind+')),(2,NULL::'+kind+')) a(k,v) ORDER BY a.k,a.v NULLS FIRST')
    if args.subcase in (None, 'nullable_group_key'):
        check('SELECT k FROM (VALUES (1),(1),(CAST(NULL AS INTEGER))) s(k) GROUP BY k ORDER BY k NULLS FIRST')
    if args.subcase in (None, 'constant_group_nonempty'):
        check('SELECT 1 FROM business.items WHERE id<2 GROUP BY 1')
    if args.subcase in (None, 'constant_group_empty'):
        check('SELECT 1 FROM business.items WHERE id<0 GROUP BY 1')
    if args.subcase in (None, 'narrowing_key_gate'):
        sql='SELECT a.k,a.k=ANY(SELECT MAX(b.v) FROM (VALUES (2147483648::bigint,1),(2::bigint,2)) b(k,v) WHERE CAST(b.k AS INTEGER)=a.k GROUP BY b.v) FROM (VALUES (1),(2)) a(k)'
        check(sql)
    (root/'mixed-numeric-quantified-acceptance.json').write_text(json.dumps({'queries':evidence,'narrowing_gate':sql if args.subcase in (None, 'narrowing_key_gate') else None},indent=2)+'\n')
    print('PASS mixed integer/DECIMAL quantified '+str(len(evidence))+' native results and retained PG checks',flush=True);return

def run_native_analyzer(*, args, client, db, explain_native, file, literal, query, root, typed):
    if args.subcase is not None and args.subcase not in (
        'integer_division_output_oid', 'integer_addition_output_oid', 'average_output_oid', 'empty_average_output_oid',
        'sum_numeric_output_oid', 'compiled_sql_uses_native_master_plan', 'force_generic_plan_unbounded_direct', 'force_generic_plan_unbounded_coalesce',
        'force_generic_plan_fixed_numeric', 'force_custom_plan_unbounded_direct', 'force_custom_plan_unbounded_coalesce', 'force_custom_plan_fixed_numeric',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    evidence=[]
    for case_id, (sql, expected, oid) in (
        ('integer_division_output_oid', ('SELECT id/2 AS value FROM business.items WHERE id=3',[['1.5']],701)),
        ('integer_addition_output_oid', ('SELECT id+1 AS value FROM business.items WHERE id=3',[['4']],23)),
        ('average_output_oid', ('SELECT AVG(amount) AS value FROM business.orders',[[str(db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]],701)),
        ('empty_average_output_oid', ('SELECT AVG(amount) AS value FROM business.orders WHERE user_id<0',[[None]],701)),
        ('sum_numeric_output_oid', ('SELECT SUM(amount) AS value FROM business.orders',[[str(db.execute('SELECT SUM(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]],1700)),
    ):
        if args.subcase not in (None, case_id):
            continue
        rows,errors,description,_=client.query(sql);assert not errors and rows==expected,(sql,rows,errors,expected)
        at=description.index(b'\0',2)+1;assert struct.unpack_from('!I',description,at+6)[0]==oid,(sql,description)
        evidence.append({'sql':sql,'rows':rows,'oid':oid})
    for mode in ['force_generic_plan','force_custom_plan']:
        query('SET plan_cache_mode='+mode)
        for case_id, projection in (('unbounded_direct', '$1::numeric'), ('unbounded_coalesce', 'COALESCE($1::numeric,0)')):
            if args.subcase not in (None, f'{mode}_{case_id}'):
                continue
            rows,errors,_,_=client.query('PREPARE denied_numeric(numeric) AS SELECT '+projection+' FROM business.orders WHERE user_id=1')
            assert not rows and errors and errors[0]['C']=='0A000',(mode,projection,rows,errors)
        if args.subcase in (None, mode + '_fixed_numeric'):
            query('PREPARE fixed_numeric(numeric) AS SELECT CAST($1 AS numeric(18,2)) FROM business.orders WHERE user_id=1')
            assert query('EXECUTE fixed_numeric(1.25)')==[['1.25']]
            assert query('EXECUTE fixed_numeric(NULL)')==[[None]]
            query('DEALLOCATE fixed_numeric')
    query('SET plan_cache_mode=auto')
    if args.subcase in (None, 'compiled_sql_uses_native_master_plan'):
        saved=root/'native-sql-explain.bound'
        saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal('SELECT id/2 AS quotient FROM business.items WHERE id=3')+')')[0][0])
        description=explain_native(['--native-query',saved,'--shared-table','items='+str(typed)])
        assert 'native_fragment' in description and 'planning_path legacy' not in description,description
        (root/'native-master-sql-explain.log').write_text(description)
    (root/'native-analyzer.json').write_text(json.dumps({
        'queries': evidence, 'selected_case': args.subcase,
        'unbounded_numeric_output_rejected': args.subcase is None or '_unbounded_' in args.subcase,
        'fixed_numeric_parameter_supported': args.subcase is None or args.subcase.endswith('_fixed_numeric'),
    }, indent=2)+'\n')
    print('PASS unified native Analyzer arithmetic/aggregate/public parameter provenance',root)
    return

def run_native_default(*, args, query, root):
    if args.subcase is not None and args.subcase not in (
        'system_catalog_and_local_sql', 'cached_generic_native_plan', 'cached_generic_partition_changes',
        'custom_native_replanning',
    ):
        raise ValueError(f'unknown native-default subcase: {args.subcase}')
    partition_checks = []
    if args.subcase in (None, 'system_catalog_and_local_sql'):
        assert query("SELECT proname FROM pg_catalog.pg_proc WHERE pronamespace='pg_catalog'::regnamespace AND proname IN ('lemo_scalar_value','lemo_slice_bounds','lemo_deferred_error','lemo_sort_demand')")==[]
        assert query('SELECT 1')==[['1']]
    if args.subcase in (None, 'cached_generic_native_plan'):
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
    if args.subcase in (None, 'cached_generic_partition_changes'):
        query('SET plan_cache_mode=force_generic_plan')
        query('PREPARE native_default_grouped(bigint) AS '
              'SELECT amount,COUNT(*) AS n FROM business.orders WHERE user_id>$1 GROUP BY amount')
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
    if args.subcase in (None, 'custom_native_replanning'):
        query('SET plan_cache_mode=force_custom_plan')
        query('PREPARE native_default_custom(bigint) AS SELECT count(*) FROM business.orders WHERE user_id>$1')
        assert query('EXECUTE native_default_custom(997)')==[['2']]
        assert query('EXECUTE native_default_custom(998)')==[['1']]
        query('DEALLOCATE native_default_custom; SET plan_cache_mode=auto')
        assert query('SELECT count(*) FROM business.orders')==[['1000']]
    (root/'native-default.json').write_text(json.dumps({
        'planning_path': 'native' if args.subcase != 'system_catalog_and_local_sql' else None,
        'cached_generic_native_preserved': args.subcase in (None, 'cached_generic_native_plan'),
        'custom_replanning_preserved': args.subcase in (None, 'custom_native_replanning'),
        'system_sql_preserved': args.subcase in (None, 'system_catalog_and_local_sql', 'cached_generic_native_plan'),
        'cached_generic_partition_checks': partition_checks,
    }, indent=2)+'\n')
    print('PASS native planning/fresh preparation/cached native Portal',root)
    return

def run_native_lifecycle(*, args, binary, children, client, clients, db, endpoint, failed, file, frontend, install, literal, master_process, postmaster, query, replace_client, root, sockets, start, worker_process):
    from test_pg_parameters import PARAMETER_CASES, check_parameters

    lifecycle_cases = (
        'average_native_result_and_oid', 'average_empty_input', 'read_write_transaction_rejection', 'repeatable_read_rejection',
        'cursor_fetch_and_savepoint_recovery', 'psql_native_query', 'libpq_native_query',
        'cancel_running_query', 'statement_timeout_and_subtransaction_recovery', 'replace_killed_worker_during_query', 'disconnect_releases_portal',
        'backend_death_releases_portal_and_reconnects', 'master_loss_releases_portal_and_frontend_survives',
    )
    if args.subcase is not None and args.subcase not in (*lifecycle_cases, *PARAMETER_CASES):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    query('SET lemo.query_result_batch_rows=4')
    if args.subcase in (None, 'average_native_result_and_oid'):
        rows,errors,average_desc,_=client.query('SELECT AVG(amount) AS mean FROM business.orders')
        assert not errors and math.isclose(float(rows[0][0]),db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0],rel_tol=1e-12),(rows,errors)
        at=average_desc.index(b'\0',2)+1;assert struct.unpack_from('!I',average_desc,at+6)[0]==701,average_desc
    if args.subcase in (None, 'average_empty_input'):
        assert query('SELECT AVG(amount) FROM business.orders WHERE user_id<0')==[[None]]

    def diagnostics():return rpc(endpoint,6,'LEMO_CLUSTER 1 diagnostics')
    def empty_registry(timeout=6):
        deadline=time.monotonic()+timeout
        while 'LEMO_QUERIES 1 0' not in diagnostics():
            assert time.monotonic()<deadline,diagnostics();time.sleep(.02)
    def engine_stats():return {k:int(v) for k,v in (item.split('=') for item in query('SELECT pg_catalog.lemo_execution_stats()')[0][0].split())}
    if args.subcase in (None, 'read_write_transaction_rejection'):
        query('BEGIN');failed('SELECT COUNT(*) FROM business.orders','25006');query('ROLLBACK')
    if args.subcase in (None, 'repeatable_read_rejection'):
        query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');failed('SELECT COUNT(*) FROM business.orders','0A000');query('ROLLBACK')
    parameters = None
    if args.subcase is None or args.subcase in PARAMETER_CASES:
        parameters = check_parameters(client, query, failed, engine_stats, empty_registry,
                                      native=True, subcase=args.subcase)
    if args.subcase in (None, 'cursor_fetch_and_savepoint_recovery'):
        query('BEGIN READ ONLY; DECLARE native_cursor NO SCROLL CURSOR FOR SELECT id FROM business.items')
        assert len(query('FETCH FORWARD 2 FROM native_cursor'))==2
        assert len(query('FETCH FORWARD ALL FROM native_cursor'))==21
        query('SAVEPOINT negative_fetch');failed('FETCH FORWARD -1 FROM native_cursor','0A000');query('ROLLBACK TO SAVEPOINT negative_fetch; CLOSE native_cursor; COMMIT')
    if args.subcase in (None, 'psql_native_query'):
        # Independent clients use the same native planning path.
        options=''
        environment=dict(os.environ,PGOPTIONS=options)
        result=subprocess.run(list(map(str,[install/'bin/psql','-XAt','-h',sockets,'-p','55439','-d','postgres','-c','SELECT COUNT(*) FROM business.orders'])),env=environment,capture_output=True,text=True,timeout=30)
        assert result.returncode==0 and result.stdout.strip()=='1000',(result.stdout,result.stderr)
        empty_registry()
    if args.subcase in (None, 'libpq_native_query'):
        options = ''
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
    if args.subcase in (None, 'cancel_running_query'):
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
    if args.subcase in (None, 'statement_timeout_and_subtransaction_recovery'):
        if args.subcase is not None:
            query('PREPARE cancel_bound AS SELECT COUNT(*) FROM business.orders WHERE user_id >= $1')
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
    if args.subcase in (None, 'replace_killed_worker_during_query'):
        from pg_worker_replacement import check_worker_replacement
        def run_replacement_command(command):
            import subprocess
            return subprocess.check_output(list(map(str, command)), text=True, timeout=15)
        worker_process = check_worker_replacement(
            binary=binary, root=root, endpoint=endpoint, start=start,
            run=run_replacement_command, children=children, client=client, db=db,
            worker_process=worker_process, diagnostics=diagnostics,
            empty_registry=empty_registry,
            gate_root=root/'worker' if args.worker_replacement_fixture else None,
            expected_mean=db.execute('SELECT AVG(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])
    # Disconnect and SIGKILL cover both proactive cleanup and lease fallback.
    def suspended():
        c=Client(sockets/'.s.PGSQL.55439');clients.append(c)
        assert not c.query('SET lemo.query_result_batch_rows=4')[1]
        parse=b'held\0SELECT id FROM business.items\0'+struct.pack('!H',0);bind=b'held_portal\0held\0'+struct.pack('!HHH',0,0,0)
        c.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'E',b'held_portal\0'+struct.pack('!I',2))+packet(b'H'))
        rows,errors,_,kind=c.read_until(b's');assert len(rows)==2 and not errors and kind==b's';assert 'LEMO_QUERIES 1 1' in diagnostics();return c
    if args.subcase in (None, 'disconnect_releases_portal'):
        disconnected=suspended();disconnected.close();empty_registry(timeout=2)
    if args.subcase in (None, 'backend_death_releases_portal_and_reconnects'):
        # A backend SIGKILL makes PG restart sibling backends too. Retire
        # the idle control connection before the fault; reconnect below.
        client.close()
        killed=suspended();os.kill(killed.key[0],signal.SIGKILL);killed.socket.close();empty_registry(timeout=6)
        deadline=time.monotonic()+10
        while True:
            try:replacement=Client(sockets/'.s.PGSQL.55439');break
            except (OSError,RuntimeError):assert time.monotonic()<deadline;time.sleep(.05)
        client=replacement;clients.append(client);replace_client(client);assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
    path = None
    if args.subcase in (None, 'master_loss_releases_portal_and_frontend_survives'):
        held=suspended()
        master_process.kill();master_process.wait(timeout=5)
        held.socket.sendall(packet(b'E',b'held_portal\0'+struct.pack('!I',0))+packet(b'H'))
        _,errors,_,_=held.read_until(b's');assert errors and errors[0]['C']=='08006',errors
        held.socket.sendall(packet(b'S'));held.read_until(b'Z')
        assert query('SELECT 1')==[['1']]
        assert (frontend/'data/postmaster.pid').read_text().splitlines()[0]==postmaster
        path=engine_stats();assert path['executor_entries']==0 and path['custom_scan_plans']==0,path
    (root/'native-lifecycle.json').write_text(json.dumps({'parameters':parameters,'path':path,'master_loss_sqlstate':'08006' if path is not None else None,'selected_case':args.subcase},indent=2)+'\n')
    print('PASS native resident Portal/parameters/cancel/lease/Worker replacement/master loss',root)
    return

def run_native_relations(*, args, client, db, file, literal, money, query, root):
    known_subcases = (
        'cross_values', 'cross_duplicates_and_nulls', 'cross_empty', 'comma_join',
        'full_using_duplicates_and_nulls', 'left_using', 'natural_join', 'full_using_alias', 'full_using_alias_projection', 'full_using_numeric_coercion', 'merged_key_permission_granted', 'natural_join_permission_denied', 'merged_key_permission_revocation',
        'distinct_on_nulls', 'distinct_on_expression', 'distinct_on_hidden_order_slice', 'distinct_on_multiple_keys', 'distinct_on_order_prefix_error',
        'describe_cached_distinct_on', 'describe_cached_distinct_on_generic', 'describe_cached_distinct_on_custom',
        'native_distinct_on_plan',
    )
    if args.subcase is not None and args.subcase not in known_subcases:
        raise ValueError(f'unknown native-relations subcase: {args.subcase}')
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
    scenarios = [
        ('cross_values', 'SELECT a.n,b.m FROM (VALUES (1),(2)) a(n) CROSS JOIN (VALUES (10),(20)) b(m) ORDER BY 1,2'),
        ('cross_duplicates_and_nulls', 'SELECT a.n,b.m FROM (VALUES (1),(1),(NULL::integer)) a(n) CROSS JOIN (VALUES (10),(NULL::integer)) b(m) ORDER BY 1 NULLS LAST,2 NULLS LAST'),
        ('cross_empty', 'SELECT a.n,b.m FROM (VALUES (1),(2)) a(n) CROSS JOIN (SELECT m FROM (VALUES (10)) v(m) WHERE false) b ORDER BY 1,2'),
        ('comma_join', 'SELECT a.user_id,b.user_id FROM business.orders a,business.orders b WHERE a.user_id<2 AND b.user_id<2 ORDER BY 1,2'),
        ('full_using_duplicates_and_nulls', 'SELECT * FROM (VALUES (1::bigint,10),(1,11),(NULL,30)) l(n,a) FULL JOIN (VALUES (1::bigint,50),(2,60),(NULL,70)) r(n,b) USING(n) ORDER BY n NULLS LAST,a NULLS LAST,b NULLS LAST'),
        ('left_using', 'SELECT l.user_id,r.amount FROM business.orders l LEFT JOIN business.orders r USING(user_id) WHERE l.user_id<3 ORDER BY 1,2 NULLS LAST'),
        ('natural_join', 'SELECT user_id,amount FROM business.orders l NATURAL JOIN business.orders r WHERE user_id<4 ORDER BY 1'),
        ('full_using_alias', 'SELECT j.user_id FROM (business.orders l FULL JOIN business.orders r USING(user_id)) j WHERE j.user_id<3 ORDER BY 1'),
        ('full_using_alias_projection', 'SELECT j.n,CAST(coalesce(j.a,j.b) AS numeric(8,2)) FROM ((VALUES (1,10),(NULL::integer,30)) l(n,a) FULL JOIN (VALUES (1,50),(2,60)) r(n,b) USING(n)) j ORDER BY j.n NULLS LAST,j.a NULLS LAST,j.b NULLS LAST'),
        ('full_using_numeric_coercion', 'SELECT n FROM (VALUES (1::integer),(2),(2147483647)) l(n) FULL JOIN (VALUES (1.25::numeric(8,2)),(2.00::numeric(8,2))) r(n) USING(n) ORDER BY 1'),
        ('distinct_on_nulls', 'SELECT DISTINCT ON (n) n,v FROM (VALUES (1,10),(1,20),(2,30),(NULL,1),(NULL,2)) t(n,v) ORDER BY n NULLS LAST,v DESC'),
        ('distinct_on_expression', 'SELECT DISTINCT ON (user_id%3) user_id%3 AS k,amount FROM business.orders WHERE user_id<12 ORDER BY user_id%3,amount DESC NULLS LAST,user_id'),
        ('distinct_on_hidden_order_slice', 'SELECT DISTINCT ON (user_id%3) amount FROM business.orders WHERE user_id<12 ORDER BY user_id%3,amount DESC NULLS LAST,user_id LIMIT 2 OFFSET 1'),
        ('distinct_on_multiple_keys', 'SELECT DISTINCT ON (k,n) k,n,v FROM (VALUES (1,1,10),(1,1,20),(1,2,30),(2,NULL,40),(2,NULL,50)) t(k,n,v) ORDER BY k,n NULLS LAST,v DESC'),
    ]
    for name, sql in scenarios:
        if args.subcase not in (None, name):
            continue
        relation_check(sql)
    body='SELECT DISTINCT ON (n) n,v FROM (VALUES (1.250,10),(1.250,20),(2.500,30)) t(n,v) ORDER BY n,v DESC'
    if args.subcase in (None, 'describe_cached_distinct_on',
                        'describe_cached_distinct_on_generic', 'describe_cached_distinct_on_custom'):
        statement=b'native_relations_describe'
        client.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,(errors,statement_desc)
        for plan, mode in (('generic', 'force_generic_plan'), ('custom', 'force_custom_plan')):
            if args.subcase not in (None, 'describe_cached_distinct_on', f'describe_cached_distinct_on_{plan}'):
                continue
            query('SET plan_cache_mode='+mode);portal=('relations_'+mode).encode()
            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            rows,errors,portal_desc,_=client.read_until(b'Z');assert not errors and portal_desc==statement_desc and rows==[['1.250','20'],['2.500','30']],(mode,errors,rows,portal_desc,statement_desc)
        query('SET plan_cache_mode=auto')
    if args.subcase in (None, 'merged_key_permission_granted', 'natural_join_permission_denied',
                        'merged_key_permission_revocation'):
        query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(user_id) ON business.orders TO lemo_reader; SET ROLE lemo_reader')
        prepared = False
        try:
            if args.subcase in (None, 'merged_key_permission_granted', 'merged_key_permission_revocation'):
                assert query('SELECT user_id FROM business.orders l JOIN business.orders r USING(user_id) WHERE user_id=1')==[['1']]
            if args.subcase in (None, 'natural_join_permission_denied'):
                _,errors,_,_=client.query('SELECT amount FROM business.orders l NATURAL JOIN business.orders r WHERE user_id=1')
                assert errors and errors[0]['C']=='42501',errors
            if args.subcase in (None, 'merged_key_permission_revocation'):
                query('PREPARE relation_acl AS SELECT user_id FROM business.orders l JOIN business.orders r USING(user_id) WHERE user_id=1')
                prepared = True
                query('RESET ROLE; REVOKE SELECT(user_id) ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
                _,errors,_,_=client.query('EXECUTE relation_acl');assert errors and errors[0]['C']=='42501',errors
        finally:
            query('RESET ROLE')
            if prepared:
                query('DEALLOCATE relation_acl')
            query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    if args.subcase in (None, 'distinct_on_order_prefix_error'):
        _,errors,_,_=client.query('SELECT DISTINCT ON (user_id) user_id,amount FROM business.orders ORDER BY amount')
        assert errors and errors[0]['C']=='42P10',errors
    if args.subcase in (None, 'native_distinct_on_plan'):
        physical=json.loads(query('EXPLAIN (FORMAT JSON) '+body)[0][0])[0]
        assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
    stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT lemo_execution_stats()')[0][0].split())}
    assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
    (root/'native-relations-acceptance.json').write_text(json.dumps({'queries':evidence,'stats':stats},indent=2)+'\n')
    print('PASS native CROSS/USING/NATURAL/DISTINCT ON and Describe/cache',flush=True)
    return

def run_native_set_scope(*, args, client, db, file, literal, query, root):
    if args.subcase is not None and args.subcase not in (
        'ordinary_set_cte_export', 'correlated_union_all', 'correlated_intersect',
        'correlated_union_distinct', 'materialized_set_self_join',
    ):
        raise ValueError(f'unknown native-set-scope subcase: {args.subcase}')
    if args.subcase in (None, 'ordinary_set_cte_export'):
        set_cte = ("WITH q AS (SELECT user_id AS n FROM business.orders WHERE user_id=1 "
                   "UNION ALL SELECT 2::bigint) SELECT n FROM q")
        bound_plan, errors, _, _ = client.query('SELECT pg_catalog.lemo_compile(' + literal(set_cte) + ')')
        assert bound_plan and not errors, errors
        (root/'ordinary-set-cte.plan').write_text(bound_plan[0][0])
        print('PASS ordinary set CTE Binder/export', flush=True)
    prefix='WITH x AS MATERIALIZED (SELECT user_id AS k FROM business.orders WHERE user_id<$1) '
    bodies = [
        ('correlated_union_all', prefix+'SELECT u.k,u.v FROM (SELECT a.k,(SELECT AVG(b.k) FROM x b WHERE b.k<=a.k) AS v FROM x a UNION ALL SELECT a.k,CAST(NULL AS double precision) FROM x a) u ORDER BY 1,2 NULLS LAST'),
        ('correlated_intersect', prefix+'SELECT count(*) FROM (SELECT a.k,EXISTS(SELECT 1 FROM x b WHERE b.k=a.k) AS v FROM x a INTERSECT SELECT a.k,EXISTS(SELECT 1 FROM x b WHERE b.k<=a.k) FROM x a) u'),
        ('correlated_union_distinct', prefix+'SELECT DISTINCT u.k FROM (SELECT a.k,(SELECT max(b.k) FROM x b WHERE b.k=a.k) AS v FROM x a UNION SELECT a.k,(SELECT max(b.k) FROM x b WHERE b.k<a.k) FROM x a) u ORDER BY 1'),
        ('materialized_set_self_join', 'WITH x AS MATERIALIZED (SELECT user_id AS k,CAST(user_id AS double precision) AS v FROM business.orders WHERE user_id<$1 UNION ALL SELECT a.user_id,(SELECT AVG(b.user_id) FROM business.orders b WHERE b.user_id<=a.user_id) FROM business.orders a WHERE a.user_id<$1) SELECT count(*) FROM x a JOIN x b ON a.k=b.k'),
    ]
    evidence=[]
    failures=[]
    for mode in ['force_generic_plan','force_custom_plan']:
        query('SET plan_cache_mode='+mode)
        for index, (case_id, body) in enumerate(bodies):
            if args.subcase not in (None, case_id):
                continue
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
                # Record each independent mode/value case, then fail after writing evidence.
                if errors or executed_desc!=description:
                    failures.append({'mode':mode,'query':index,'value':value,'stage':'execute',
                        'errors':errors,'actual_description':executed_desc.hex() if executed_desc else None,
                        'expected_description':description.hex()})
                    evidence.append({'mode':mode,'query':index,'value':value,'status':'failed'})
                    continue
                oracle=body.replace('business.orders','read_parquet('+literal(file)+')')
                expected=db.execute(oracle,[value]).fetchall()
                def normalized(items):return Counter(tuple(None if v is None else 't' if v is True else 'f' if v is False else Decimal(str(v)) for v in row) for row in items)
                matched=normalized(rows)==normalized(expected)
                if not matched:
                    failures.append({'mode':mode,'query':index,'value':value,'stage':'result',
                                     'rows':repr(rows),'expected':repr(expected)})
                evidence.append({'mode':mode,'query':index,'value':value,'rows':len(rows),
                                 'status':'passed' if matched else 'failed'})
            query('DEALLOCATE '+name)
    query('SET plan_cache_mode=auto')
    (root/'native-set-scope.json').write_text(json.dumps({
        'queries': evidence, 'failures': failures,
        'materialized_cte': bool(evidence), 'full_lexical_root': bool(evidence),
    }, indent=2)+'\n')
    assert not failures, failures
    print('PASS native set probe lexical CTE/SubLinks/generic/custom scopes',root)
    return

def run_native_subqueries(*, args, client, db, file, literal, query, root):
    known_subcases = (
        'disjunctive_correlated_count', 'joined_alias_scalar', 'correlated_numeric_cast', 'correlated_max', 'correlated_empty_count', 'correlated_null_safe_count', 'nested_outer_reference', 'nested_alias_shadowing', 'materialized_outer_reference', 'correlated_values_max',
        'grouped_scalar_cardinality', 'distinct_scalar_cardinality', 'distinct_scalar_overflow', 'distinct_scalar_boundary', 'shared_materialized_scalar', 'empty_scalar', 'scalar_cardinality_session_recovery',
        'row_aggregate_quantified', 'row_sum_quantified', 'row_window_quantified', 'row_having_quantified', 'lazy_projection_quantified', 'scalar_aggregate_quantified', 'scalar_window_quantified', 'scalar_having_quantified', 'exists_and_not_exists', 'filter_in', 'quantified_null_and_empty', 'correlated_any_all', 'row_in',
        'values_scalar', 'derived_values_scalar', 'materialized_values_scalar', 'values_scalar_exists', 'values_scalar_integer_division', 'values_integer_division', 'values_typed_null', 'values_lazy_case', 'values_lazy_coalesce', 'wide_scalar_aggregate', 'values_scalar_limit_zero', 'values_scalar_limit_one',
        'prepared_correlated_scalar', 'prepared_correlated_scalar_one', 'prepared_correlated_scalar_two', 'prepared_values_scalar', 'prepared_values_scalar_one', 'prepared_values_scalar_two', 'prepared_values_scalar_null', 'describe_cached_subquery', 'describe_cached_subquery_generic', 'describe_cached_subquery_custom',
        'nested_exists_permission_granted', 'nested_scalar_permission_denied', 'nested_column_permission_revocation',
        'native_subquery_plan',
    )
    if args.subcase is not None and args.subcase not in known_subcases:
        raise ValueError(f'unknown native-subqueries subcase: {args.subcase}')
    query('SET lemo.query_partitions=5')
    if args.subcase in (None, 'disjunctive_correlated_count'):
        # The fixture has NULL amounts at IDs 0, 7 and 14. ID 7 satisfies
        # both disjuncts but must count only once. ID 15 has no match.
        correlated_count = '\n                    SELECT o.user_id, (SELECT count(*) FROM business.orders i\n                        WHERE (i.amount IS NOT DISTINCT FROM o.amount AND i.user_id < 8)\n                           OR (i.amount IS NOT DISTINCT FROM o.amount AND i.user_id BETWEEN 7 AND 14))\n                    FROM business.orders o WHERE o.user_id IN (0, 1, 2, 15)\n                    ORDER BY o.user_id\n                '
        assert query(correlated_count) == [['0','3'],['1','1'],['2','1'],['15','0']]
    ranked_grouped_scalar = '\n                SELECT o.user_id, rank() OVER (ORDER BY avg(o.amount::double precision))\n                FROM business.orders o WHERE o.user_id BETWEEN 1 AND 3\n                GROUP BY o.user_id\n                HAVING avg(o.amount::double precision) > 0.9 *\n                    (SELECT avg(i.amount::double precision) FROM business.orders i\n                     WHERE i.user_id {predicate} GROUP BY i.user_id)\n                ORDER BY o.user_id\n            '
    if args.subcase in (None, 'grouped_scalar_cardinality'):
        assert query(ranked_grouped_scalar.format(predicate='= 1')) == [['1','1'],['2','2'],['3','3']]
        assert query(ranked_grouped_scalar.format(predicate='< 0')) == []
        _, errors, _, _ = client.query(ranked_grouped_scalar.format(predicate='BETWEEN 1 AND 2'))
        assert errors and errors[0]['C'] == '21000' and 'SCALAR_SUBQUERY_TOO_MANY_ROWS' in errors[0]['M'], errors
    distinct_scalar = '\n                SELECT o.user_id FROM business.orders o WHERE o.user_id BETWEEN 1 AND 3\n                AND o.user_id >= (SELECT DISTINCT {value} FROM business.orders i WHERE {predicate})\n                ORDER BY o.user_id\n            '
    if args.subcase in (None, 'distinct_scalar_cardinality'):
        assert query(distinct_scalar.format(value='i.user_id + 1', predicate='i.user_id = 1')) == [['2'],['3']]
        assert query(distinct_scalar.format(value='i.user_id % 2 + 1', predicate='i.user_id IN (1, 3)')) == [['2'],['3']]
        assert query(distinct_scalar.format(value='i.user_id + 1', predicate='i.user_id < 0')) == []
        _, errors, _, _ = client.query(distinct_scalar.format(value='i.user_id + 1', predicate='i.user_id BETWEEN 1 AND 2'))
        assert errors and errors[0]['C'] == '21000' and 'SCALAR_SUBQUERY_TOO_MANY_ROWS' in errors[0]['M'], errors
    if args.subcase in (None, 'distinct_scalar_overflow'):
        _, errors, _, _ = client.query(distinct_scalar.format(
            value='i.user_id + 9223372036854775807::bigint', predicate='i.user_id = 1'))
        assert errors and 'overflow in addition' in errors[0]['M'].lower(), errors
    if args.subcase in (None, 'distinct_scalar_boundary'):
        assert query(distinct_scalar.format(
            value='i.user_id + 9223372036854775805::bigint', predicate='i.user_id = 1')) == []
    shared_scalar = '\n                WITH threshold AS MATERIALIZED (\n                    SELECT max(user_id) AS cutoff FROM business.orders WHERE {predicate}\n                )\n                SELECT o.user_id FROM business.orders o\n                WHERE o.user_id >= (SELECT cutoff FROM threshold)\n                  AND o.user_id <= (SELECT cutoff FROM threshold)\n                ORDER BY o.user_id\n            '
    if args.subcase in (None, 'shared_materialized_scalar'):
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
    scenarios = [
        ('correlated_numeric_cast', 'SELECT o.user_id, (SELECT o.user_id::numeric) FROM business.orders o '
                                    'WHERE o.user_id < 4 ORDER BY 1'),
        ('joined_alias_scalar', 'SELECT j.n,(SELECT max(v.m) FROM (VALUES (1,10),(2,20)) v(n,m) WHERE v.n=j.n) FROM ((VALUES (1),(2),(3)) l(n) LEFT JOIN (VALUES (1),(2)) r(n) USING(n)) j ORDER BY j.n'),
        ('row_aggregate_quantified', 'SELECT (count(*),max(user_id))=ANY(SELECT k,n FROM (VALUES (4::bigint,3::bigint),(NULL::bigint,3::bigint)) v(k,n)),(count(*),max(user_id))<>ALL(SELECT k,n FROM (VALUES (4::bigint,3::bigint),(NULL::bigint,3::bigint)) v(k,n)) FROM business.orders WHERE user_id<4'),
        ('row_sum_quantified', 'SELECT (sum(user_id),count(*))=ANY(SELECT s,n FROM (VALUES (6::bigint,4::bigint),(NULL::bigint,4::bigint)) v(s,n)) FROM business.orders WHERE user_id<4'),
        ('row_window_quantified', 'SELECT user_id,(row_number() OVER(ORDER BY user_id),count(*) OVER())=ANY(SELECT n,c FROM (VALUES (1::bigint,3::bigint),(3::bigint,NULL::bigint)) v(n,c)) FROM business.orders WHERE user_id<3 ORDER BY user_id'),
        ('row_having_quantified', 'SELECT amount IS NULL AS g,count(*) FROM business.orders GROUP BY amount IS NULL HAVING (count(*),max(user_id))=ANY(SELECT count(*),max(user_id) FROM business.orders GROUP BY amount IS NULL) ORDER BY 1'),
        ('lazy_projection_quantified', "SELECT CASE WHEN user_id<0 THEN abs('-9223372036854775808'::bigint+user_id) ELSE user_id END,(row_number() OVER(ORDER BY user_id),user_id)=ANY(SELECT n,k FROM (VALUES (1::bigint,0::bigint),(3::bigint,2::bigint)) v(n,k)) FROM business.orders WHERE user_id<3 ORDER BY user_id"),
        ('correlated_max', 'SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id) AS value FROM business.orders o WHERE o.user_id<4 ORDER BY 1'),
        ('values_scalar', 'VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<4)),((SELECT amount FROM business.orders WHERE user_id<0)),(NULL::bigint) ORDER BY 1 NULLS LAST'),
        ('derived_values_scalar', 'SELECT n,COALESCE(n,0) FROM (VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<4)),(NULL::bigint)) v(n) ORDER BY 1 NULLS LAST'),
        ('materialized_values_scalar', 'WITH x(n) AS MATERIALIZED(VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<4)),(NULL::bigint)) SELECT n FROM x ORDER BY 1 NULLS LAST'),
        ('values_scalar_exists', 'VALUES ((SELECT count(*) FROM business.orders WHERE user_id<3),EXISTS(SELECT 1 FROM business.orders WHERE user_id=1)),(NULL::bigint,false) ORDER BY 1 NULLS LAST'),
        ('values_scalar_integer_division', 'VALUES ((SELECT 3/2)),(2) ORDER BY 1'),
        ('values_integer_division', 'VALUES (3/2),(2) ORDER BY 1'),
        ('values_typed_null', 'VALUES ((SELECT NULL::numeric(8,3))),(NULL::numeric(8,3))'),
        ('scalar_aggregate_quantified', 'SELECT count(*)=ANY(SELECT n FROM (VALUES (4::bigint),(NULL::bigint)) v(n)),count(*)<ALL(SELECT n FROM (VALUES (5::bigint),(NULL::bigint)) v(n)) FROM business.orders WHERE user_id<4'),
        ('scalar_window_quantified', 'SELECT user_id,row_number() OVER(ORDER BY user_id)=ANY(SELECT n FROM (VALUES (1::bigint),(3::bigint)) v(n)) FROM business.orders WHERE user_id<3 ORDER BY user_id'),
        ('scalar_having_quantified', 'SELECT amount IS NULL AS g,count(*) FROM business.orders GROUP BY amount IS NULL HAVING count(*)>ANY(SELECT n FROM (VALUES (2::bigint),(NULL::bigint)) v(n)) ORDER BY 1'),
        ('correlated_empty_count', 'SELECT o.user_id,(SELECT count(*) FROM business.orders i WHERE i.user_id<0 AND i.user_id=o.user_id) AS value FROM business.orders o WHERE o.user_id<4 ORDER BY 1'),
        ('correlated_null_safe_count', 'SELECT o.user_id,(SELECT count(*) FROM business.orders i WHERE i.amount IS NOT DISTINCT FROM o.amount) AS value FROM business.orders o WHERE o.user_id<3 ORDER BY 1'),
        ('empty_scalar', 'SELECT o.user_id,(SELECT amount FROM business.orders i WHERE i.user_id<0) AS value FROM business.orders o WHERE o.user_id<3 ORDER BY 1'),
        ('exists_and_not_exists', 'SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id AND i.amount IS NOT NULL),NOT EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id<0) FROM business.orders o WHERE o.user_id<4 ORDER BY 1'),
        ('filter_in', 'SELECT o.user_id FROM business.orders o WHERE o.user_id<4 AND o.user_id IN(SELECT i.user_id FROM business.orders i WHERE i.amount IS NOT NULL) ORDER BY 1'),
        ('quantified_null_and_empty', 'SELECT o.user_id,o.amount IN(SELECT n FROM (VALUES (NULL::bigint),(1::bigint)) v(n)),o.amount NOT IN(SELECT i.amount FROM business.orders i WHERE i.user_id<0),o.amount<ALL(SELECT i.amount FROM business.orders i WHERE i.user_id<0),o.amount>ANY(SELECT n FROM (VALUES (NULL::bigint)) v(n)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1'),
        ('correlated_any_all', 'SELECT o.user_id,o.amount<=ALL(SELECT i.amount FROM business.orders i WHERE i.user_id<=o.user_id),o.amount<>ANY(SELECT i.amount FROM business.orders i WHERE i.user_id<=o.user_id) FROM business.orders o WHERE o.user_id<4 ORDER BY 1'),
        ('row_in', 'SELECT o.user_id,(o.user_id,o.amount) IN(SELECT k,a FROM (VALUES (0::bigint,NULL::bigint),(1::bigint,1::bigint),(NULL::bigint,2::bigint)) v(k,a)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1'),
        ('nested_outer_reference', 'SELECT a.user_id,(SELECT max(b.amount) FROM business.orders b WHERE b.user_id=(SELECT max(c.user_id) FROM business.orders c WHERE c.user_id<=a.user_id)) FROM business.orders a WHERE a.user_id<4 ORDER BY 1'),
        ('nested_alias_shadowing', 'SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders o WHERE o.user_id<2 AND EXISTS(SELECT 1 FROM business.orders z WHERE z.user_id=o.user_id)) FROM business.orders o WHERE o.user_id<3 ORDER BY 1'),
        ('materialized_outer_reference', 'WITH x AS MATERIALIZED(SELECT user_id,amount FROM business.orders WHERE user_id<3) SELECT x.user_id,(SELECT count(*) FROM business.orders i WHERE i.user_id=x.user_id) FROM x ORDER BY 1'),
        ('correlated_values_max', 'SELECT o.user_id,(SELECT max(n) FROM (VALUES (1::bigint),(2::bigint),(NULL::bigint)) v(n) WHERE n<=o.user_id) FROM business.orders o WHERE o.user_id<4 ORDER BY 1'),
    ]
    for name, sql in scenarios:
        if args.subcase not in (None, name):
            continue
        if name == 'nested_outer_reference':
            for statement in (sql, 'EXPLAIN (FORMAT JSON) ' + sql):
                rows, errors, _, _ = client.query(statement)
                assert not rows and len(errors) == 1 and errors[0]['C'] == '0A000' and (
                    'native optimizer attribute escapes its input scope' in errors[0]['M']), (statement, rows, errors)
        else:
            subquery_check(sql)
            if name == 'values_integer_division':
                subquery_check('SELECT n,3/2 FROM (VALUES (3/2),(2)) v(n) ORDER BY n')
    if args.subcase in (None, 'prepared_correlated_scalar', 'prepared_correlated_scalar_one', 'prepared_correlated_scalar_two'):
        query('PREPARE native_subquery_cached(bigint) AS SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id AND i.user_id<=$1) FROM business.orders o WHERE o.user_id<3 ORDER BY 1')
        for case_id, value in (
            ('prepared_correlated_scalar_one', '1'),
            ('prepared_correlated_scalar_two', '2'),
        ):
            if args.subcase not in (None, 'prepared_correlated_scalar', case_id):
                continue
            subquery_check('EXECUTE native_subquery_cached('+value+')','SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id AND i.user_id<='+value+') FROM business.orders o WHERE o.user_id<3 ORDER BY 1')
    if args.subcase in (None, 'prepared_values_scalar', 'prepared_values_scalar_one', 'prepared_values_scalar_two', 'prepared_values_scalar_null'):
        query('PREPARE native_values_subquery_cached(bigint) AS VALUES ((SELECT max(amount) FROM business.orders WHERE user_id<=$1)),(NULL::bigint) ORDER BY 1 NULLS LAST')
        for case_id, value in (
            ('prepared_values_scalar_one', '1'),
            ('prepared_values_scalar_two', '2'),
            ('prepared_values_scalar_null', 'NULL'),
        ):
            if args.subcase not in (None, 'prepared_values_scalar', case_id):
                continue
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
    if args.subcase in (None, 'values_lazy_coalesce'):
        unused_scalar = 'VALUES (COALESCE(7::bigint,' + scalar + '))'
        subquery_check(unused_scalar, 'VALUES (7::bigint)')
        outcomes.append({'sql':unused_scalar,'outcome':'constant 7'})
        check_scalar_cardinality('VALUES (COALESCE(NULL::bigint,' + scalar + '))')
    if args.subcase in (None, 'wide_scalar_aggregate'):
        wide_sum = 'SUM(CAST(9223372036854775807 AS bigint))'
        subquery_check('SELECT CAST((SELECT '+wide_sum+' FROM business.orders WHERE user_id<2) AS numeric(38,0))')
        subquery_check('SELECT CAST((SELECT '+wide_sum+' FROM business.orders WHERE user_id<0) AS numeric(38,0))')
        check_scalar_cardinality('SELECT CAST((SELECT '+wide_sum+
                                 ' FROM business.orders WHERE user_id<2 GROUP BY user_id) AS numeric(38,0))')
    lazy_scenarios = [
        ('values_lazy_case', 'VALUES (CASE WHEN true THEN 7::bigint ELSE (SELECT amount FROM business.orders WHERE user_id<2) END)'),
        ('values_scalar_limit_zero', 'SELECT n FROM (VALUES (7::bigint),((SELECT amount FROM business.orders WHERE user_id<2))) v(n) LIMIT 0'),
        ('values_scalar_limit_one', 'SELECT n FROM (VALUES (7::bigint),((SELECT amount FROM business.orders WHERE user_id<2))) v(n) LIMIT 1'),
    ]
    for name, sql in lazy_scenarios:
        if args.subcase not in (None, name):
            continue
        oracle=sql.replace('business.orders','read_parquet('+literal(file)+')')
        try:db.execute(oracle).fetchall();oracle_error=None
        except duckdb.Error as failure:oracle_error=str(failure)
        if oracle_error is None:subquery_check(sql);outcomes.append({'sql':sql,'outcome':'rows'})
        else:
            assert 'more than one row' in oracle_error.lower(), (sql, oracle_error)
            check_scalar_cardinality(sql)
    body='SELECT o.user_id,(SELECT max(i.amount) FROM business.orders i WHERE i.user_id=o.user_id) AS scalar_value,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id) AS present FROM business.orders o WHERE o.user_id<3 ORDER BY 1'
    if args.subcase in (None, 'describe_cached_subquery', 'describe_cached_subquery_generic', 'describe_cached_subquery_custom'):
        statement=b'native_subquery_describe'
        client.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,(errors,statement_desc)
        for plan, mode in (('generic', 'force_generic_plan'), ('custom', 'force_custom_plan')):
            if args.subcase not in (None, 'describe_cached_subquery', f'describe_cached_subquery_{plan}'):
                continue
            query('SET plan_cache_mode='+mode);portal=('subqueries_'+mode).encode()
            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            rows,errors,portal_desc,_=client.read_until(b'Z');assert not errors and portal_desc==statement_desc and len(rows)==3,(mode,errors,rows,portal_desc,statement_desc)
        query('SET plan_cache_mode=auto')
    if args.subcase in (None, 'nested_column_permission_revocation', 'nested_exists_permission_granted', 'nested_scalar_permission_denied'):
        query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(user_id) ON business.orders TO lemo_reader; SET ROLE lemo_reader')
        prepared = False
        try:
            if args.subcase in (None, 'nested_exists_permission_granted'):
                assert query('SELECT o.user_id,EXISTS(SELECT 1 FROM business.orders i WHERE i.user_id=o.user_id) FROM business.orders o WHERE o.user_id=1')==[['1','t']]
            if args.subcase in (None, 'nested_scalar_permission_denied'):
                _,errors,_,_=client.query('SELECT (SELECT max(i.amount) FROM business.orders i) FROM business.orders o WHERE o.user_id=1');assert errors and errors[0]['C']=='42501',errors
            if args.subcase in (None, 'nested_column_permission_revocation'):
                query('RESET ROLE; GRANT SELECT(amount) ON business.orders TO lemo_reader; SET ROLE lemo_reader; PREPARE nested_acl AS SELECT (SELECT max(i.amount) FROM business.orders i) FROM business.orders o WHERE o.user_id=1')
                prepared = True
                query('RESET ROLE; REVOKE SELECT(amount) ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
                _,errors,_,_=client.query('EXECUTE nested_acl');assert errors and errors[0]['C']=='42501',errors
        finally:
            query('RESET ROLE')
            if prepared:
                query('DEALLOCATE nested_acl')
            query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    if args.subcase in (None, 'scalar_cardinality_session_recovery'):
        check_scalar_cardinality('SELECT (SELECT amount FROM business.orders WHERE user_id<2) FROM business.orders o WHERE user_id=1')
        assert query('SELECT count(*) FROM business.orders')==[['1000']]
    if args.subcase in (None, 'native_subquery_plan'):
        physical=json.loads(query('EXPLAIN (FORMAT JSON) '+body)[0][0])[0]
        assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
    stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT lemo_execution_stats()')[0][0].split())}
    assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
    (root/'native-subqueries-acceptance.json').write_text(json.dumps({'queries':evidence,'outcomes':outcomes,'stats':stats},indent=2)+'\n')
    print('PASS native subqueries, lexical correlation, NULL/empty and cardinality',flush=True)
    return

def run_native_values(*, args, client, db, file, literal, query, root):
    if args.subcase is not None and args.subcase not in (
        'sort_key_and_null_placement', 'limit_all', 'null_limit', 'null_offset',
        'offset_at_end', 'ties_non_null', 'ties_null', 'ties_after_offset',
        'ties_limit_zero', 'slice_description', 'slice_empty_description', 'bytea_with_null',
        'timestamptz_with_null', 'decimal_typmod_through_relation_and_cte', 'smallint_integer', 'integer_bigint',
        'integer_numeric', 'real_double', 'boolean', 'text',
        'null_first_integer', 'null_first_bigint', 'null_first_double', 'null_first_boolean',
        'null_first_text', 'null_first_date', 'null_first_time', 'null_first_timestamp',
        'null_first_uuid', 'null_first_numeric', 'untyped_null_rows', 'untyped_null_derived_rows',
        'null_smallint', 'null_integer', 'null_bigint', 'null_numeric',
        'null_real', 'null_double', 'null_boolean', 'null_text',
        'null_bytea', 'null_uuid', 'null_date', 'null_time',
        'null_timestamp', 'null_timestamptz', 'decimal_narrow_then_wide', 'decimal_wide_then_narrow',
        'mixed_columns_common_types', 'aliased_columns_common_types', 'values_column_coercion',
        'values_division_binding', 'values_division_parameters', 'values_column_parameters',
        'integer_division_result_oid', 'prepared_numeric_reuse',
        'describe_generic_and_custom_plan', 'native_values_plan', 'decimal_rows', 'computed_decimal', 'exact_fraction_38',
        'conditional_result_binding',
        'division', 'implicit_cte', 'aggregate', 'window',
        'empty_filter', 'null_only_numeric', 'left_join', 'union_all',
        'derived_duplicate_aliases', 'cte_duplicate_aliases', 'row_width', 'derived_row_width',
        'ambiguous_derived_alias', 'ambiguous_cte_alias', 'too_many_derived_aliases', 'too_many_cte_aliases',
        'too_many_cte_reference_aliases', 'order_by_zero', 'negative_limit', 'negative_offset',
        'order_by_out_of_range', 'unknown_order_column', 'incompatible_values', 'incompatible_derived_values',
    ):
        raise ValueError(f'unknown native-values subcase: {args.subcase}')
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
    if args.subcase in (None, 'conditional_result_binding'):
        _, types = native_values_check(
            "SELECT CASE WHEN i=1 THEN 7::bigint WHEN i=2 THEN n ELSE 3::integer END, "
            "coalesce(n, 7::bigint), least(n, 7::bigint, 3::integer), greatest(n, 7::bigint, 3::integer) "
            "FROM (VALUES (1,NULL::smallint),(2,9::smallint),(3,1::smallint)) AS v(i,n) ORDER BY i")
        assert types == [(20, -1)] * 4, types
    if args.subcase in (None, 'exact_fraction_38'):
        fraction = '0.12345678901234567890123456789012345678'
        _, types = native_values_check(
            f"VALUES ({fraction}), (-{fraction}), (NULL::numeric) ORDER BY 1 NULLS LAST",
            f"VALUES ('{fraction}'::DECIMAL(38,38)), ('-{fraction}'::DECIMAL(38,38)), "
            "(NULL::DECIMAL(38,38)) ORDER BY 1 NULLS LAST")
        assert types == [(1700, (38 << 16) + 38 + 4)], types
        _, projection_types = native_values_check(
            f"SELECT {fraction}, abs(-{fraction}) FROM business.orders LIMIT 1",
            f"SELECT '{fraction}'::DECIMAL(38,38), '{fraction}'::DECIMAL(38,38)")
        assert projection_types == types * 2, projection_types
    if args.subcase in (None, 'sort_key_and_null_placement'):
        for sort_key in ('column2', '2'):
            for direction, expected in (
                ('ASC NULLS LAST', [["3", "a"], ["1", "z"], ["2", None]]),
                ('DESC NULLS FIRST', [["2", None], ["1", "z"], ["3", "a"]]),
            ):
                sql = f"VALUES (1,'z'::TEXT),(2,NULL),(3,'a') ORDER BY {sort_key} {direction}"
                assert query(sql) == expected, sql
    for case_id, scenario in (
        ('limit_all', ('LIMIT ALL', [["1"], ["2"], ["3"]])),
        ('null_limit', ('LIMIT NULL OFFSET 1', [["2"], ["3"]])),
        ('null_offset', ('LIMIT 2 OFFSET NULL', [["1"], ["2"]])),
        ('offset_at_end', ('OFFSET 3 ROWS FETCH NEXT 1 ROW ONLY', [])),
    ):
        if args.subcase not in (None, case_id):
            continue
        clause, expected = scenario
        sql = f"VALUES (3),(1),(2) ORDER BY column1 {clause}"
        assert query(sql) == expected, sql
    for case_id, scenario in (
        ('ties_non_null', ("ORDER BY 1 NULLS LAST FETCH FIRST 1 ROW WITH TIES", [("1", "a"), ("1", "b")])),
        ('ties_null', ("ORDER BY 1 NULLS FIRST FETCH FIRST 1 ROW WITH TIES", [(None, "n"), (None, "m")])),
        ('ties_after_offset', ("ORDER BY 1 DESC NULLS LAST OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES",
         [("1", "a"), ("1", "b")])),
        ('ties_limit_zero', ("ORDER BY 1 FETCH FIRST 0 ROWS WITH TIES", [])),
    ):
        if args.subcase not in (None, case_id):
            continue
        clause, expected = scenario
        sql = f"VALUES (1,'a'::TEXT),(2,'c'),(1,'b'),(NULL,'n'),(NULL,'m') {clause}"
        assert Counter(map(tuple, query(sql))) == Counter(expected), sql
    for case_id, scenario in (
        ('slice_description', (1, [["2", "b"]])),
        ('slice_empty_description', (0, [])),
    ):
        if args.subcase not in (None, case_id):
            continue
        limit, expected = scenario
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
    for case_id, scenario in (
        ('decimal_rows', 'VALUES (NULL::numeric),(1.25),(-3000.125) ORDER BY 1 NULLS LAST'),
        ('computed_decimal', 'SELECT n+0.125 AS computed FROM (VALUES (1.25),(2.500),(NULL::numeric)) v(n) ORDER BY 1 NULLS LAST'),
        ('division', 'SELECT n/2 AS quotient FROM (VALUES (1),(2),(NULL::integer)) v(n) ORDER BY 1 NULLS LAST'),
        ('implicit_cte', 'WITH x(n) AS (VALUES (1.250),(2.500),(NULL::numeric)) SELECT n*2 FROM x ORDER BY 1 NULLS LAST'),
        ('aggregate', 'SELECT count(*),avg(n),sum(n),min(n),max(n) FROM (VALUES (1.250),(2.500),(NULL::numeric)) v(n)'),
        ('window', 'SELECT n,row_number() OVER(ORDER BY n) FROM (VALUES (1.250),(2.500)) v(n) ORDER BY n'),
        ('empty_filter', 'SELECT n FROM (VALUES (1.250),(2.500)) v(n) WHERE false'),
        ('null_only_numeric', 'SELECT n FROM (VALUES (NULL::numeric),(NULL::numeric)) v(n)'),
        ('left_join', 'SELECT v.n,o.amount FROM (VALUES (1::bigint),(2),(NULL::bigint)) v(n) LEFT JOIN business.orders o ON v.n=o.user_id ORDER BY v.n NULLS LAST'),
        ('union_all', 'SELECT n FROM (VALUES (1.250),(2.500)) v(n) UNION ALL SELECT n FROM (VALUES (3.125)) w(n) ORDER BY 1'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql = scenario
        native_values_check(sql)
    for case_id, scenario in (
        ('smallint_integer', ('VALUES (1::SMALLINT),(2::INTEGER),(NULL::INTEGER) ORDER BY 1 NULLS LAST', 23)),
        ('integer_bigint', ('VALUES (1::INTEGER),(2::BIGINT),(NULL::BIGINT) ORDER BY 1 NULLS LAST', 20)),
        ('integer_numeric', ('VALUES (1::INTEGER),(2.25::NUMERIC(8,2)),(NULL::NUMERIC) ORDER BY 1 NULLS LAST', 1700)),
        ('real_double', ('VALUES (1.25::REAL),(2.5::DOUBLE PRECISION),(NULL::DOUBLE PRECISION) ORDER BY 1 NULLS LAST', 701)),
        ('boolean', ('VALUES (TRUE),(FALSE),(NULL::BOOLEAN) ORDER BY 1 NULLS LAST', 16)),
        ('text', ("VALUES ('a'::TEXT),('你好'),(NULL::TEXT) ORDER BY 1 NULLS LAST", 25)),
        ('null_first_integer', ('VALUES (NULL),(1::SMALLINT),(2::INTEGER) ORDER BY 1 NULLS FIRST', 23)),
        ('null_first_bigint', ('VALUES (NULL),(1::INTEGER),(2::BIGINT) ORDER BY 1 NULLS FIRST', 20)),
        ('null_first_double', ('VALUES (NULL),(1.25::REAL),(2.5::DOUBLE PRECISION) ORDER BY 1 NULLS FIRST', 701)),
        ('null_first_boolean', ('VALUES (NULL),(TRUE),(FALSE) ORDER BY 1 NULLS FIRST', 16)),
        ('null_first_text', ("VALUES (NULL),('a'::TEXT),('你好') ORDER BY 1 NULLS FIRST", 25)),
        ('null_first_date', ("VALUES (NULL),(DATE '2024-02-29'),(DATE '2024-03-01') ORDER BY 1 NULLS FIRST", 1082)),
        ('null_first_time', ("VALUES (NULL),(TIME '01:02:03.123456'),(TIME '02:03:04.123456') ORDER BY 1 NULLS FIRST", 1083)),
        ('null_first_timestamp', ("VALUES (NULL),(TIMESTAMP '2024-02-29 01:02:03.123456'),"
         "(TIMESTAMP '2024-03-01 00:00:00') ORDER BY 1 NULLS FIRST", 1114)),
        ('null_first_uuid', ("VALUES (NULL),('00000000-0000-0000-0000-000000000001'::UUID),"
         "('00000000-0000-0000-0000-000000000002'::UUID) ORDER BY 1 NULLS FIRST", 2950)),
        ('null_first_numeric', ("VALUES (NULL),(1::INTEGER),(2.25::NUMERIC(8,2)) ORDER BY 1 NULLS FIRST", 1700)),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql, oid = scenario
        _, types = native_values_check(sql)
        assert len(types) == 1 and types[0][0] == oid, (sql, types, oid)
    if args.subcase in (None, 'bytea_with_null'):
        bytea_sql = r"VALUES (NULL),('\x00ff'::BYTEA) ORDER BY 1 NULLS FIRST"
        rows, errors, description, _ = client.query(bytea_sql)
        assert not errors and rows == [[None], [r'\x00ff']] and description, (bytea_sql, rows, errors)
        field = description.index(b'\0', 2) + 1
        assert struct.unpack_from('!I', description, field + 6)[0] == 17, (bytea_sql, description)
    for case_id, scenario in (
        ('untyped_null_rows', "VALUES (NULL),(NULL)"),
        ('untyped_null_derived_rows', "SELECT x FROM (VALUES (NULL),(NULL)) AS v(x)"),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql = scenario
        rows, types = native_values_check(sql)
        assert rows == [[None], [None]] and [field[0] for field in types] == [25], (sql, rows, types)

    if args.subcase in (None, 'timestamptz_with_null'):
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
    for case_id, scenario in (
        ('null_smallint', ("SMALLINT", 21)),
        ('null_integer', ("INTEGER", 23)),
        ('null_bigint', ("BIGINT", 20)),
        ('null_numeric', ("NUMERIC(12,2)", 1700)),
        ('null_real', ("REAL", 700)),
        ('null_double', ("DOUBLE PRECISION", 701)),
        ('null_boolean', ("BOOLEAN", 16)),
        ('null_text', ("TEXT", 25)),
        ('null_bytea', ("BYTEA", 17)),
        ('null_uuid', ("UUID", 2950)),
        ('null_date', ("DATE", 1082)),
        ('null_time', ("TIME", 1083)),
        ('null_timestamp', ("TIMESTAMP", 1114)),
        ('null_timestamptz', ("TIMESTAMPTZ", 1184)),
    ):
        if args.subcase not in (None, case_id):
            continue
        kind, oid = scenario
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
    if args.subcase in (None, 'decimal_typmod_through_relation_and_cte'):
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
    for case_id, scenario in (
        ('decimal_narrow_then_wide', (narrow, wide)),
        ('decimal_wide_then_narrow', (wide, narrow)),
    ):
        if args.subcase not in (None, case_id):
            continue
        first, second = scenario
        sql = f"VALUES ({first}),({second}),(NULL) ORDER BY 1 NULLS LAST"
        result, fields = native_values_check(sql)
        assert len(fields) == 1 and fields[0][0] == 1700, (sql, fields)
        assert result[2] == [None], (sql, result)
        assert [Decimal(row[0]) for row in result[:2]] == [
            Decimal("9007199254740993.25"), Decimal("9007199254740993.251"),
        ], (sql, result)
    for case_id, scenario in (
        ('mixed_columns_common_types', (
            "VALUES (1,NULL,1.25::REAL,'你好'::TEXT), "
            "(2,9007199254740993::BIGINT,2.5::DOUBLE PRECISION,NULL) ORDER BY 1",
            [23, 20, 701, 25],
        )),
        ('aliased_columns_common_types', (
            "SELECT flag,k,day FROM (VALUES (1,TRUE,1::SMALLINT,NULL), "
            "(2,NULL,2::INTEGER,DATE '2024-02-29')) AS v(id,flag,k,day) ORDER BY id",
            [16, 23, 1082],
        )),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql, oids = scenario
        _, types = native_values_check(sql)
        assert [oid for oid, _ in types] == oids, (sql, types, oids)
    for case_id, scenario in (
        ('derived_duplicate_aliases', "SELECT v.* FROM (VALUES (1,2)) AS v(x,x)"),
        ('cte_duplicate_aliases', "WITH v(x,x) AS (VALUES (1,2)) SELECT v.* FROM v"),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql = scenario
        assert query(sql) == [["1", "2"]], sql
    for case_id, scenario in (
        ('row_width', ("VALUES (1),(2,3)", "42601")),
        ('derived_row_width', ("SELECT * FROM (VALUES (1,2),(3)) AS v(a,b)", "42601")),
        ('ambiguous_derived_alias', ("SELECT v.x FROM (VALUES (1,2)) AS v(x,x)", "42702")),
        ('ambiguous_cte_alias', ("WITH v(x,x) AS (VALUES (1,2)) SELECT v.x FROM v", "42702")),
        ('too_many_derived_aliases', ("SELECT * FROM (VALUES (1,2)) AS v(a,b,c)", "42P10")),
        ('too_many_cte_aliases', ("WITH v(a,b,c) AS (VALUES (1,2)) SELECT * FROM v", "42P10")),
        ('too_many_cte_reference_aliases', ("WITH v AS (VALUES (1,2)) SELECT * FROM v AS named(a,b,c)", "42P10")),
        ('order_by_zero', ("VALUES (1,2) ORDER BY 0", "42P10")),
        ('negative_limit', ("VALUES (1),(2) LIMIT -1", "2201W")),
        ('negative_offset', ("VALUES (1),(2) OFFSET -1", "2201X")),
        ('order_by_out_of_range', ("VALUES (1,2) ORDER BY 3", "42P10")),
        ('unknown_order_column', ("VALUES (1,2) ORDER BY column3", "42703")),
        ('incompatible_values', ("VALUES (1),(TRUE)", "42804")),
        ('incompatible_derived_values', ("SELECT * FROM (VALUES (1,DATE '2024-02-29'),(2,FALSE)) AS v(k,x)", "42804")),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql, state = scenario
        rows, errors, description, _ = client.query(sql)
        assert not rows and not description and [error['C'] for error in errors] == [state], (
            sql, rows, errors, description,
        )
        assert query('VALUES (1)') == [['1']]
        evidence.append({'sql': sql, 'rows': 0, 'sqlstate': state})
    if args.subcase in (None, 'values_column_coercion'):
        # PG preselects BIGINT and REAL from the nominal integer quotient.
        # Only a user CAST may narrow the actual DOUBLE before column binding.
        for sql in (
            'VALUES (3/2), (4::bigint) ORDER BY 1',
            'VALUES (4::bigint), (3/2) ORDER BY 1',
            'SELECT n FROM (VALUES (16777217/1), (2::real)) AS v(n) ORDER BY n',
            'VALUES ((SELECT 3)/2), (4::bigint) ORDER BY 1',
            'WITH v(n) AS (VALUES (NULL::bigint), (3/2)) SELECT n FROM v ORDER BY n NULLS LAST',
        ):
            _, types = native_values_check(sql)
            assert types == [(701, -1)], (sql, types)
        _, types = native_values_check(
            'VALUES (CAST(3/2 AS bigint), (3/2)::real, (3/2)::numeric(8,2)), '
            '(4::bigint, 4::real, 4::numeric(8,2)) ORDER BY 1')
        assert types == [(20, -1), (700, -1), (1700, (8 << 16) + 6)], types
        # The outer BIGINT-to-REAL coercion surrounds a user cast.
        _, types = native_values_check('VALUES ((3/2)::bigint), (4::real) ORDER BY 1')
        assert types == [(700, -1)], types
        _, types = native_values_check(
            "VALUES (DATE '2024-02-29'), (TIMESTAMP '2024-03-01 12:30:00') ORDER BY 1")
        assert types == [(1114, -1)], types
    if args.subcase in (None, 'values_division_binding'):
        _, types = native_values_check(
            'VALUES (3/2, (3/2)+1, CAST(3/2 AS numeric(8,2)), 3::numeric(8,2)/2), '
            '(-5/2, (NULL::integer/2)+1, NULL::numeric(8,2), NULL::numeric(8,2)/2) ORDER BY 1')
        assert types == [(701, -1), (701, -1), (1700, (8 << 16) + 6), (701, -1)], types
        _, types = native_values_check('VALUES (CASE WHEN FALSE THEN 1/0 ELSE 3/2 END, 3::real/2::real)')
        assert types == [(701, -1), (700, -1)], types
        _, types = native_values_check('VALUES ((SELECT 3)/2), (5/2) ORDER BY 1')
        assert types == [(701, -1)], types
        _, types = native_values_check('VALUES (NULLIF(3/2,1)), (NULLIF(2/2,1)) ORDER BY 1 NULLS LAST')
        assert types == [(701, -1)], types
        rows, errors, _, _ = client.query('VALUES (1/0)')
        assert not rows and len(errors) == 1 and errors[0]['C'] == 'XX000', (rows, errors)
        assert 'division by zero' in errors[0]['M'].lower(), errors
        native_values_check('VALUES (3/2)')
    for case_id, sql in (
        ('values_division_parameters', b'SELECT n FROM (VALUES ($1::integer/2)) AS v(n)'),
        ('values_column_parameters',
         b'SELECT n FROM (VALUES (0,$1::integer/2),(1,4::bigint)) AS v(i,n) WHERE i=0'),
    ):
        if args.subcase not in (None, case_id):
            continue
        statement = case_id.encode() + b'\0'
        client.socket.sendall(packet(b'P', statement + sql + b'\0' + struct.pack('!HI', 1, 23)) +
                              packet(b'D', b'S' + statement) + packet(b'S'))
        _, errors, description, _ = client.read_until(b'Z')
        assert not errors and description, (sql, errors)
        assert struct.unpack_from('!I', description, description.index(b'\0', 2) + 7)[0] == 701, description
        try:
            for mode in ('force_generic_plan', 'force_custom_plan'):
                query('SET plan_cache_mode=' + mode)
                for param, expected in ((b'3', '1.5'), (b'-5', '-2.5'), (None, None)):
                    value = struct.pack('!i', -1) if param is None else struct.pack('!i', len(param)) + param
                    bind = b'\0' + statement + struct.pack('!HH', 0, 1) + value + struct.pack('!H', 0)
                    client.socket.sendall(packet(b'B', bind) + packet(b'D', b'P\0') +
                                          packet(b'E', b'\0' + struct.pack('!I', 0)) + packet(b'S'))
                    rows, errors, portal, _ = client.read_until(b'Z')
                    assert not errors and portal == description, (mode, param, errors, description, portal)
                    assert rows == [[expected]], (mode, param, rows)
                    evidence.append({'sql': sql.decode(), 'mode': mode, 'rows': rows})
        finally:
            query('SET plan_cache_mode=auto')
    if args.subcase in (None, 'integer_division_result_oid'):
        _,types=native_values_check('SELECT n/2 AS quotient FROM (VALUES (1),(2)) v(n) ORDER BY 1')
        assert types[0][0]==701,types
    if args.subcase in (None, 'prepared_numeric_reuse'):
        query('PREPARE native_values_cached(numeric) AS SELECT n+0.125 FROM (VALUES ($1::numeric(8,3)),(NULL::numeric(8,3))) v(n) ORDER BY 1 NULLS LAST')
        for value in ('1.250','-2.125'):
            native_values_check('EXECUTE native_values_cached('+value+')','SELECT n+0.125 FROM (VALUES ('+value+'::DECIMAL(8,3)),(NULL::DECIMAL(8,3))) v(n) ORDER BY 1 NULLS LAST')
    if args.subcase in (None, 'describe_generic_and_custom_plan'):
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
    if args.subcase in (None, 'native_values_plan'):
        physical=json.loads(query('EXPLAIN (FORMAT JSON) SELECT n FROM (VALUES (1),(2)) v(n)')[0][0])[0]
        assert physical['Planning Path']=='native' and 'fallback disabled' in physical['Distributed Plan'],physical
    stats={key:int(value) for key,value in (x.split('=') for x in query('SELECT lemo_execution_stats()')[0][0].split())}
    assert stats['executor_entries']==0 and stats['custom_scan_plans']==0,stats
    (root/'native-values-acceptance.json').write_text(json.dumps({'queries':evidence,'stats':stats},indent=2)+'\n')
    print('PASS native VALUES Binder types, Describe/cache and Worker execution',flush=True)
    return

def run_native_with_ties(*, args, client, query, root):
    if args.subcase is not None and args.subcase not in (
        'boundary_peers', 'offset_inside_peer_group', 'descending_null_peers',
        'maximum_offset_and_fetch', 'zero_fetch_skips_invalid_cast', 'fetch_skips_invalid_cast_after_peers',
        'correlated_in', 'correlated_exists_zero_fetch', 'correlated_scalar_aggregate',
        'prepared_fetch_reuse_and_error_recovery', 'describe_parameterized_fetch', 'hidden_order_column_permissions',
    ):
        raise ValueError(f'unknown native-with-ties subcase: {args.subcase}')
    peers="(VALUES (1,10),(1,11),(1,12),(2,20),(2,21),(NULL::integer,30)) v(k,n)"
    evidence=[]
    def ties_check(sql,wanted):
        rows=query(sql);assert Counter(map(tuple,rows))==Counter(map(tuple,wanted)),(sql,rows,wanted)
        evidence.append({'sql':sql,'rows':rows})
    if args.subcase in (None, 'boundary_peers'):
        ties_check('SELECT n FROM '+peers+' ORDER BY k FETCH FIRST 2 ROWS WITH TIES', [['10'],['11'],['12']])
    if args.subcase in (None, 'offset_inside_peer_group'):
        ties_check('SELECT k FROM '+peers+' ORDER BY k OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES', [['1'],['1']])
    if args.subcase in (None, 'descending_null_peers'):
        ties_check('SELECT n FROM '+peers+' ORDER BY k DESC NULLS FIRST FETCH FIRST 1 ROW WITH TIES', [['30']])
    if args.subcase in (None, 'maximum_offset_and_fetch'):
        ties_check('SELECT n FROM '+peers+' ORDER BY k OFFSET 9223372036854775807 ROWS FETCH FIRST 9223372036854775807 ROWS WITH TIES', [])
    if args.subcase in (None, 'zero_fetch_skips_invalid_cast'):
        ties_check("SELECT CAST(s AS integer) FROM (VALUES ('bad')) v(s) ORDER BY s FETCH FIRST 0 ROWS WITH TIES", [])
    if args.subcase in (None, 'fetch_skips_invalid_cast_after_peers'):
        ties_check("SELECT CAST(s AS integer) FROM (VALUES (1,'7'),(2,'bad')) v(k,s) ORDER BY k FETCH FIRST 1 ROW WITH TIES", [['7']])
    rhs='(VALUES (1,7,1),(1,8,1),(1,9,2),(2,9,1)) b(k,v,s)'
    if args.subcase in (None, 'correlated_in'):
        ties_check('SELECT a.k,8 IN(SELECT b.v FROM '+rhs+' WHERE b.k=a.k ORDER BY b.s FETCH FIRST 1 ROW WITH TIES) FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k', [['1','t'],['2','f'],['3','f']])
    if args.subcase in (None, 'correlated_exists_zero_fetch'):
        ties_check('SELECT a.k,EXISTS(SELECT b.v FROM '+rhs+' WHERE b.k=a.k ORDER BY b.s FETCH FIRST 0 ROWS WITH TIES) FROM (VALUES (1),(2),(3)) a(k)', [['1','f'],['2','f'],['3','f']])
    if args.subcase in (None, 'correlated_scalar_aggregate'):
        ties_check('SELECT a.k,(SELECT max(b.v) FROM '+rhs+' WHERE b.k=a.k ORDER BY max(b.v) FETCH FIRST 1 ROW WITH TIES) FROM (VALUES (1),(2),(3)) a(k)', [['1','9'],['2','9'],['3',None]])
    if args.subcase in (None, 'prepared_fetch_reuse_and_error_recovery'):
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
    if args.subcase in (None, 'describe_parameterized_fetch'):
        statement=b'native_ties_describe'
        client.socket.sendall(packet(b'P',statement+b'\0SELECT id FROM business.items ORDER BY amount FETCH FIRST $1 ROWS WITH TIES\0'+struct.pack('!H',1)+struct.pack('!I',20))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,description,_=client.read_until(b'Z');assert not errors and description,(errors,description)
    if args.subcase in (None, 'hidden_order_column_permissions'):
        query('CREATE ROLE lemo_reader; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(id) ON business.items TO lemo_reader; SET ROLE lemo_reader')
        rows,errors,_,_=client.query('SELECT id FROM business.items ORDER BY amount FETCH FIRST 0 ROWS WITH TIES');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
        query('RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    (root/'native-with-ties.json').write_text(json.dumps({
        'queries': evidence,
        'generic_custom': args.subcase in (None, 'prepared_fetch_reuse_and_error_recovery'),
        'describe': args.subcase in (None, 'describe_parameterized_fetch'),
        'hidden_order_acl': args.subcase in (None, 'hidden_order_column_permissions'),
    }, indent=2)+'\n')
    print('PASS native WITH TIES peers/offset/parameters/correlation/Describe/ACL',root)
    return

def run_nested_scalar(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'nested_max', 'count_empty_input', 'restricted_max', 'coalesce_prefix',
        'inline_cte', 'nullable_duplicates', 'outer_scalar_multiple_rows',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('nested_max', 'SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('count_empty_input', 'SELECT a.id,(SELECT (SELECT COUNT(*) FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('restricted_max', 'SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id AND c.id<2) FROM business.items b WHERE b.id=a.id AND b.id<3) FROM business.items a ORDER BY a.id'),
        ('coalesce_prefix', 'SELECT a.id,COALESCE((SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.id=a.id),-1) FROM business.items a ORDER BY a.id LIMIT 3'),
        ('inline_cte', 'WITH rhs AS (SELECT id,amount FROM business.items) SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM rhs c WHERE c.id=b.id) FROM rhs b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('nullable_duplicates', 'SELECT a.k,(SELECT (SELECT MAX(c.v) FROM (VALUES (1,CAST(NULL AS INTEGER)),(1,CAST(NULL AS INTEGER)),(2,7),(2,7)) c(k,v) WHERE c.k=b.k) FROM (VALUES (1),(2),(CAST(NULL AS INTEGER))) b(k) WHERE b.k=a.k) FROM (VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k) ORDER BY a.k NULLS FIRST'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    if args.subcase in (None, 'outer_scalar_multiple_rows'):
        sql='SELECT a.id,(SELECT (SELECT MAX(c.amount) FROM business.items c WHERE c.id=b.id) FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id'
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
    (root/'nested-scalar-acceptance.json').write_text(json.dumps({'queries':evidence,'cardinality_error':{'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']} if args.subcase in (None, 'outer_scalar_multiple_rows') else None},indent=2)+'\n')
    print('PASS nested scalar '+str(len(evidence))+' PG results and cardinality error',flush=True);return

def run_network_frontend_boundaries(*, args, client, failed, literal, query):
    if args.subcase is not None and args.subcase not in (
        'block_comment_quoted_identifiers',
        'line_comment_grouping',
        'literal_date_subtraction',
        'external_date_difference',
        'external_date_minus_integer',
        'collation_rejection_projection',
        'collation_rejection_ordering',
        'default_collation_order',
        'session_namespace',
        'source_ddl_arguments_null_schema',
        'source_ddl_arguments_null_relation',
        'source_ddl_arguments_null_source',
        'source_ddl_arguments_empty_schema',
        'source_ddl_arguments_empty_relation',
        'source_ddl_arguments_empty_source',
        'source_ddl_permissions',
        'source_ddl_quoted_name',
        'prepared_search_path',
        'projection_alias_filter',
        'grouped_projection_alias',
        'binder_recovery_missing_column',
        'binder_recovery_missing_relation',
        'binder_recovery_missing_function',
        'binder_recovery_non_boolean_where',
        'binder_recovery_grouping_ungrouped_argument',
        'binder_recovery_grouping_expression',
        'binder_recovery_nested_aggregate',
        'binder_recovery_aggregate_group_key',
        'binder_recovery_ungrouped_having',
        'binder_recovery_scalar_subquery_width',
        'binder_recovery_in_subquery_width',
        'binder_recovery_any_subquery_width',
        'binder_recovery_all_subquery_width',
        'binder_recovery_not_in_subquery_width',
        'binder_recovery_some_subquery_width',
        'binder_recovery_row_less_than',
        'binder_recovery_row_greater_equal',
        'binder_recovery_mixed_aggregate_projection',
        'binder_recovery_ambiguous_join_column',
        'binder_recovery_ungrouped_projection',
        'binder_recovery_ungrouped_join_having',
        'binder_recovery_distinct_order_by_column',
        'binder_recovery_distinct_order_by_expression',
        'binder_recovery_distinct_on_order_mismatch',
        'binder_recovery_fetch_with_ties_no_order',
        'binder_recovery_offset_fetch_with_ties_no_order',
        'binder_recovery_order_ordinal_out_of_range',
        'binder_recovery_group_ordinal_out_of_range',
        'binder_recovery_where_projection_alias',
        'binder_recovery_duplicate_derived_column',
        'binder_recovery_duplicate_relation_alias',
        'binder_recovery_hidden_derived_column',
        'binder_recovery_hidden_using_alias_column',
        'binder_recovery_hidden_relation_name',
        'binder_recovery_having_projection_alias',
        'binder_recovery_ambiguous_order_alias',
        'binder_recovery_set_operand_width',
        'binder_recovery_duplicate_cte',
        'binder_recovery_casefold_duplicate_cte',
        'binder_recovery_forward_cte_reference',
        'binder_recovery_cte_alias_too_wide',
        'binder_recovery_hidden_cte_column',
        'binder_recovery_incomplete_select',
        'pattern_rejection_ilike',
        'pattern_rejection_not_ilike',
        'pattern_rejection_ilike_escape',
        'pattern_rejection_similar',
        'pattern_rejection_not_similar',
        'pattern_rejection_regex',
        'pattern_rejection_regex_insensitive',
        'pattern_rejection_not_regex',
        'pattern_rejection_not_regex_insensitive',
        'table_creation_rejection_select_into',
        'table_creation_rejection_select_into_temp',
        'table_creation_rejection_create_as',
        'table_creation_rejection_create_as_no_data',
        'table_creation_rejection_create_temp_as',
        'row_locking_rejection_update',
        'row_locking_rejection_no_key_update',
        'row_locking_rejection_share',
        'row_locking_rejection_key_share',
        'row_locking_rejection_update_nowait',
        'row_locking_rejection_update_skip_locked',
    ):
        raise ValueError(f'Unknown network frontend case: {args.subcase}')
    if args.subcase in (None, 'block_comment_quoted_identifiers'):
        assert query('/* PG comment */ SELECT o."user_id" AS "Key",o.amount AS "a""b" FROM business.orders o WHERE ((o.amount>=10)) ORDER BY o.user_id LIMIT 3')==[['10','10'],['11','11'],['12','12']]
    if args.subcase in (None, 'line_comment_grouping'):
        assert query('SELECT o.user_id,COUNT(*) AS n FROM business.orders o -- line comment\n GROUP BY o.user_id ORDER BY o.user_id LIMIT 2')==[['0','1'],['1','1']]
    if args.subcase in (None, 'literal_date_subtraction'):
        assert query("SELECT DATE '2024-03-01' - DATE '2024-02-29'") == [['1']]
    if args.subcase in (None, 'external_date_difference'):
        failed("SELECT day - DATE '2026-10-22' FROM business.items WHERE id=1", '0A000')
    if args.subcase in (None, 'external_date_minus_integer'):
        assert query('SELECT day - 1 FROM business.items WHERE id=1') == [['2026-10-22']]
    if args.subcase is None or args.subcase.startswith('collation_rejection_'):
        for case_id, sql in (
            ('collation_rejection_projection', 'SELECT label COLLATE "C" FROM business.items WHERE id=1'),
            ('collation_rejection_ordering', 'SELECT label FROM business.items WHERE id=1 ORDER BY label COLLATE "C"'),
        ):
            if args.subcase not in (None, case_id):
                continue
            failed(sql, '0A000')
    if args.subcase in (None, 'default_collation_order'):
        assert query('SELECT label FROM business.items WHERE id=1 ORDER BY label') == [['你好']]
    if args.subcase in (None, 'session_namespace'):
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
    if args.subcase is None or args.subcase.startswith('source_ddl_arguments_'):
        query('CREATE SCHEMA sql_path_fixture')
        for case_id, arguments in (('source_ddl_arguments_null_schema', "NULL,'orders','items'"), ('source_ddl_arguments_null_relation', "'sql_path_fixture',NULL,'items'"),
                          ('source_ddl_arguments_null_source', "'sql_path_fixture','orders',NULL")):
            if args.subcase not in (None, case_id):
                continue
            assert query(f'SELECT pg_catalog.lemo_source_ddl({arguments})') == [[None]], arguments
        for case_id, arguments in (('source_ddl_arguments_empty_schema', "'','orders','items'"), ('source_ddl_arguments_empty_relation', "'sql_path_fixture','','items'"),
                          ('source_ddl_arguments_empty_source', "'sql_path_fixture','orders',''")):
            if args.subcase not in (None, case_id):
                continue
            failed(f'SELECT pg_catalog.lemo_source_ddl({arguments})', '0A000')
        query('DROP SCHEMA sql_path_fixture')
    if args.subcase in (None, 'source_ddl_permissions'):
        query('CREATE SCHEMA sql_path_fixture')
        query('CREATE ROLE sql_source_ddl_reader')
        query('SET ROLE sql_source_ddl_reader')
        try:
            failed("SELECT pg_catalog.lemo_source_ddl('sql_path_fixture','orders','items')", '42501')
        finally:
            query('RESET ROLE')
            query('DROP ROLE sql_source_ddl_reader')
        query('DROP SCHEMA sql_path_fixture')
    if args.subcase in (None, 'source_ddl_quoted_name'):
        query('CREATE SCHEMA sql_path_fixture')
        quoted_ddl = query("SELECT pg_catalog.lemo_source_ddl('sql_path_fixture','Order Items','items')")[0][0]
        assert 'sql_path_fixture."Order Items"' in quoted_ddl, quoted_ddl
        query(quoted_ddl)
        assert query('SELECT COUNT(*) FROM sql_path_fixture."Order Items"') == [['23']]
        query('DROP FOREIGN TABLE sql_path_fixture."Order Items"')
        query('DROP SCHEMA sql_path_fixture')
    if args.subcase in (None, 'prepared_search_path'):
        original_search_path = query('SHOW search_path')[0][0]
        query('CREATE SCHEMA sql_path_fixture')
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
    if args.subcase in (None, 'projection_alias_filter'):
        assert query('SELECT 2-user_id AS user_id FROM business.orders '
                     'WHERE user_id=0 ORDER BY user_id') == [['2']]
    if args.subcase in (None, 'grouped_projection_alias'):
        assert query('SELECT 2-user_id AS user_id,COUNT(*) FROM business.orders '
                     'WHERE user_id<2 GROUP BY user_id HAVING user_id=0 ORDER BY user_id') == [['2', '1']]
    if args.subcase is None or args.subcase.startswith('binder_recovery_'):
        # Parser/binder guards belong to the real frontend, not the network executor fixture.
        for case_id, (sql,state) in [
            ('binder_recovery_missing_column', ('SELECT missing FROM business.orders','42703')),
            ('binder_recovery_missing_relation', ('SELECT * FROM business.unregistered_relation','42P01')),
            ('binder_recovery_missing_function', ('SELECT pg_catalog.lemo_missing_function(user_id) FROM business.orders','42883')),
            ('binder_recovery_non_boolean_where', ('SELECT user_id FROM business.orders WHERE amount','42804')),
            ('binder_recovery_grouping_ungrouped_argument', ('SELECT GROUPING(amount) FROM business.orders GROUP BY ROLLUP(user_id)','42803')),
            ('binder_recovery_grouping_expression', ('SELECT GROUPING(user_id+1) FROM business.orders GROUP BY ROLLUP(user_id)','42803')),
            ('binder_recovery_nested_aggregate', ('SELECT SUM(COUNT(*)) FROM business.orders','42803')),
            ('binder_recovery_aggregate_group_key', ('SELECT COUNT(*) FROM business.orders GROUP BY SUM(amount)','42803')),
            ('binder_recovery_ungrouped_having', ('SELECT amount FROM business.orders GROUP BY amount HAVING user_id>0','42803')),
            ('binder_recovery_scalar_subquery_width', ('SELECT (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601')),
            ('binder_recovery_in_subquery_width', ('SELECT 1 IN (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601')),
            ('binder_recovery_any_subquery_width', ('SELECT 1 = ANY (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601')),
            ('binder_recovery_all_subquery_width', ('SELECT 1 = ALL (SELECT user_id,amount FROM business.orders WHERE user_id=1)','42601')),
            ('binder_recovery_not_in_subquery_width', ('SELECT 1 NOT IN (SELECT user_id,amount FROM business.orders WHERE user_id=1)', '42601')),
            ('binder_recovery_some_subquery_width', ('SELECT 1 = SOME (SELECT user_id,amount FROM business.orders WHERE user_id=1)', '42601')),
            ('binder_recovery_row_less_than', ('SELECT ROW(1::BIGINT,1::BIGINT) < '
             '(SELECT user_id,amount FROM business.orders WHERE user_id=1)', '0A000')),
            ('binder_recovery_row_greater_equal', ('SELECT ROW(1::BIGINT,1::BIGINT) >= '
             '(SELECT user_id,amount FROM business.orders WHERE user_id<0)', '0A000')),
            ('binder_recovery_mixed_aggregate_projection', ('SELECT amount,SUM(amount) FROM business.orders','42803')),
            ('binder_recovery_ambiguous_join_column', ('SELECT amount FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id','42702')),
            ('binder_recovery_ungrouped_projection', ('SELECT user_id FROM business.orders GROUP BY amount','42803')),
            ('binder_recovery_ungrouped_join_having', ('SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id HAVING COUNT(*)>0','42803')),
            ('binder_recovery_distinct_order_by_column', ('SELECT DISTINCT user_id FROM business.orders ORDER BY amount','42P10')),
            ('binder_recovery_distinct_order_by_expression', ('SELECT DISTINCT user_id FROM business.orders ORDER BY user_id+1','42P10')),
            ('binder_recovery_distinct_on_order_mismatch', ('SELECT DISTINCT ON (user_id) user_id,amount FROM business.orders ORDER BY amount,user_id','42P10')),
            ('binder_recovery_fetch_with_ties_no_order', ('SELECT user_id FROM business.orders FETCH FIRST ROW WITH TIES','42601')),
            ('binder_recovery_offset_fetch_with_ties_no_order', ('SELECT user_id FROM business.orders OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES','42601')),
            ('binder_recovery_order_ordinal_out_of_range', ('SELECT user_id FROM business.orders ORDER BY 2','42P10')),
            ('binder_recovery_group_ordinal_out_of_range', ('SELECT user_id FROM business.orders GROUP BY 2','42P10')),
            ('binder_recovery_where_projection_alias', ('SELECT user_id AS result_key FROM business.orders WHERE result_key=1','42703')),
            ('binder_recovery_duplicate_derived_column', ('SELECT v.k FROM (SELECT user_id,amount FROM business.orders) AS v(k,k)','42702')),
            ('binder_recovery_duplicate_relation_alias', ('SELECT 1 FROM business.orders AS o, business.orders AS o','42712')),
            ('binder_recovery_hidden_derived_column', ('SELECT v.user_id FROM (SELECT user_id FROM business.orders) AS v(k)','42703')),
            ('binder_recovery_hidden_using_alias_column', ('SELECT merged.amount FROM business.orders a '
             'JOIN business.orders b USING (user_id) AS merged','42703')),
            ('binder_recovery_hidden_relation_name', ('SELECT orders.user_id FROM business.orders AS o','42P01')),
            ('binder_recovery_having_projection_alias', ('SELECT user_id,COUNT(*) AS result_count FROM business.orders GROUP BY user_id '
             'HAVING result_count>0','42703')),
            ('binder_recovery_ambiguous_order_alias', ('SELECT user_id AS result_key,amount AS result_key FROM business.orders '
             'ORDER BY result_key','42702')),
            ('binder_recovery_set_operand_width', ('SELECT user_id FROM business.orders UNION SELECT user_id,amount FROM business.orders','42601')),
            ('binder_recovery_duplicate_cte', ('WITH x AS (SELECT 1), x AS (SELECT 2) SELECT * FROM x','42712')),
            ('binder_recovery_casefold_duplicate_cte', ('WITH OrdersKey AS (SELECT 1), orderskey AS (SELECT 2) SELECT * FROM OrdersKey', '42712')),
            ('binder_recovery_forward_cte_reference', ('WITH earlier AS (SELECT key FROM later), '
             'later(key) AS (SELECT user_id FROM business.orders) SELECT key FROM earlier','42P01')),
            ('binder_recovery_cte_alias_too_wide', ('WITH renamed(key,extra) AS (SELECT user_id FROM business.orders) '
             'SELECT key FROM renamed','42P10')),
            ('binder_recovery_hidden_cte_column', ('WITH renamed(key) AS (SELECT user_id FROM business.orders) '
             'SELECT user_id FROM renamed','42703')),
            ('binder_recovery_incomplete_select', ('SELECT (','42601'))]:
            if args.subcase not in (None, case_id):
                continue
            rows, errors, _, _ = client.query(sql)
            assert not rows and errors and errors[0]['C'] == state, (sql, rows, errors)
            assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
    if args.subcase is None or args.subcase.startswith('pattern_rejection_'):
        for case_id, predicate in (
            ('pattern_rejection_ilike', "label ILIKE '%你%'"),
            ('pattern_rejection_not_ilike', "label NOT ILIKE '%你%'"),
            ('pattern_rejection_ilike_escape', "label ILIKE '你!_%' ESCAPE '!'"),
            ('pattern_rejection_similar', "label SIMILAR TO '%你%'"),
            ('pattern_rejection_not_similar', "label NOT SIMILAR TO '%你%'"),
            ('pattern_rejection_regex', "label ~ '你'"),
            ('pattern_rejection_regex_insensitive', "label ~* '你'"),
            ('pattern_rejection_not_regex', "label !~ '你'"),
            ('pattern_rejection_not_regex_insensitive', "label !~* '你'"),
        ):
            if args.subcase not in (None, case_id):
                continue
            sql = f"SELECT {predicate} FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and tags == [], (sql, rows, description, tags)
        assert query("SELECT label LIKE '%你%' FROM business.items WHERE id=1") == [["t"]]
    if args.subcase is None or args.subcase.startswith('table_creation_rejection_'):
        catalog_sql = "SELECT COUNT(*) FROM pg_catalog.pg_class WHERE relname='forbidden_network'"
        assert query(catalog_sql) == [["0"]]
        for case_id, sql in (
            ('table_creation_rejection_select_into', "SELECT user_id INTO public.forbidden_network FROM business.orders"),
            ('table_creation_rejection_select_into_temp', "SELECT user_id INTO TEMP TABLE forbidden_network FROM business.orders"),
            ('table_creation_rejection_create_as', "CREATE TABLE public.forbidden_network AS SELECT user_id FROM business.orders"),
            ('table_creation_rejection_create_as_no_data', "CREATE TABLE public.forbidden_network AS SELECT user_id FROM business.orders WITH NO DATA"),
            ('table_creation_rejection_create_temp_as', "CREATE TEMP TABLE forbidden_network AS SELECT user_id FROM business.orders"),
        ):
            if args.subcase not in (None, case_id):
                continue
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and tags == [], (sql, rows, description, tags)
            assert query(catalog_sql) == [["0"]], sql
    if args.subcase is None or args.subcase.startswith('row_locking_rejection_'):
        for case_id, locking in (
            ('row_locking_rejection_update', "FOR UPDATE"),
            ('row_locking_rejection_no_key_update', "FOR NO KEY UPDATE"),
            ('row_locking_rejection_share', "FOR SHARE"),
            ('row_locking_rejection_key_share', "FOR KEY SHARE"),
            ('row_locking_rejection_update_nowait', "FOR UPDATE OF o NOWAIT"),
            ('row_locking_rejection_update_skip_locked', "FOR UPDATE OF o SKIP LOCKED"),
        ):
            if args.subcase not in (None, case_id):
                continue
            sql = f"SELECT o.user_id FROM business.orders AS o WHERE o.user_id=1 {locking}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and tags == [], (sql, rows, description, tags)
        assert query("SELECT user_id FROM business.orders WHERE user_id=1") == [["1"]]
    print('PASS resident parser/binder guards and error recovery',flush=True)
    return

def run_postgroup_quantified(*, args, check, evidence, root):
    if args.subcase is not None and args.subcase not in (
        'plain_in', 'plain_not_in', 'plain_less_any', 'plain_greater_equal_all',
        'distinct_on_in', 'distinct_on_not_in', 'distinct_on_less_any', 'distinct_on_greater_equal_all',
        'aggregate_distinct_on_in', 'aggregate_distinct_on_not_in', 'aggregate_distinct_on_less_any', 'aggregate_distinct_on_greater_equal_all',
        'rollup_key', 'rollup_coalesced_key', 'having_distinct_on', 'count_in_projection',
        'count_in_having', 'materialized_rhs', 'empty_rollup', 'min_operand',
        'max_operand', 'filtered_count_operand',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    rhs='(VALUES (1,1,7,1),(1,1,8,2),(2,1,NULL::integer,1),(3,1,7,1),(3,2,8,1)) b(k,g,v,s)'
    lhs='(VALUES (1,7),(1,7),(2,7),(3,8),(4,7),(NULL::integer,7),(1,NULL::integer)) a(k,v)'
    for relation_id, relation in (
        ('plain', f'SELECT b.v FROM {rhs} WHERE b.k=a.k'),
        ('distinct_on', f'SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC'),
        ('aggregate_distinct_on', f'SELECT DISTINCT ON(b.g) MAX(b.v) FROM {rhs} WHERE b.k=a.k GROUP BY b.g,b.s ORDER BY b.g,b.s DESC'),
    ):
        for case_id, operation in (
            ('in', 'IN'),
            ('not_in', 'NOT IN'),
            ('less_any', '< ANY'),
            ('greater_equal_all', '>= ALL'),
        ):
            if args.subcase not in (None, relation_id + '_' + case_id):
                continue
            check(f'SELECT a.k,a.v,a.v {operation}({relation}) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    for case_id, key in (
        ('rollup_key', 'a.k'),
        ('rollup_coalesced_key', 'COALESCE(a.k,1)'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,GROUPING(a.k,a.v),a.v IN(SELECT b.v FROM {rhs} WHERE b.k={key}) FROM {lhs} GROUP BY ROLLUP(a.k,a.v) ORDER BY GROUPING(a.k,a.v),a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'having_distinct_on'):
        check(f'SELECT a.k,a.v FROM {lhs} GROUP BY a.k,a.v HAVING a.v NOT IN(SELECT DISTINCT ON(b.g) b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.g,b.s DESC) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    counts='(VALUES (1,2),(1,8),(2,NULL::integer),(3,1)) b(k,v)'
    if args.subcase in (None, 'count_in_projection'):
        check(f'SELECT a.k,a.v,COUNT(*),COUNT(*) IN(SELECT b.v FROM {counts} WHERE b.k=a.k) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'count_in_having'):
        check(f'SELECT a.k,a.v,COUNT(*) FROM {lhs} GROUP BY a.k,a.v HAVING COUNT(*) IN(SELECT b.v FROM {counts} WHERE b.k=a.k) ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'materialized_rhs'):
        check(f'WITH rhs AS MATERIALIZED (SELECT * FROM {rhs}) SELECT a.k,a.v,a.v IN(SELECT DISTINCT ON(b.g) b.v FROM rhs b WHERE b.k=a.k ORDER BY b.g,b.s DESC) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    for case_id, value in (
        ('min_operand', 'MIN(a.v)'),
        ('max_operand', 'MAX(a.v)'),
        ('filtered_count_operand', 'COUNT(*) FILTER(WHERE a.v IS NULL)'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(f'SELECT a.k,a.v,{value} IN(SELECT b.v FROM {counts} WHERE b.k=a.k) FROM {lhs} GROUP BY a.k,a.v ORDER BY a.k NULLS FIRST,a.v NULLS FIRST')
    if args.subcase in (None, 'empty_rollup'):
        check('SELECT a.k,COUNT(*),COUNT(*) IN(SELECT b.v FROM (VALUES (1,0),(1,7)) b(k,v) WHERE b.k=COALESCE(a.k,1)) FROM (VALUES (1),(2)) a(k) WHERE a.k<0 GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k')
    (root/'postgroup-quantified-acceptance.json').write_text(json.dumps({'queries':evidence},indent=2)+'\n')
    print('PASS postgroup quantified '+str(len(evidence))+' PG results',flush=True);return

def run_rank_frames(*, args, db, literal, native_baseline, peer_endpoint, query, root, typed, worker_endpoint):
    if args.subcase is not None and args.subcase not in (
        'unique_order_rows_neighbors', 'unique_order_rows_following', 'unique_order_rows_reversed', 'unique_order_range_neighbors',
        'unique_order_groups_neighbors', 'unique_order_rows_exclude_current', 'unique_order_groups_exclude_group', 'unique_order_range_exclude_ties',
        'unique_order_rows_exclude_no_others', 'peer_order_rows_neighbors', 'peer_order_groups_neighbors', 'peer_order_rows_exclude_current',
        'peer_order_groups_exclude_group', 'peer_order_range_exclude_ties', 'prepared_ranking_ignores_frame_parameters', 'rank_and_range_sum',
        'rank_and_groups_sum', 'rank_and_excluded_rows_sum', 'ntile_ignores_frame', 'constant_frame_error',
    ):
        raise ValueError(f'unknown rank-frames subcase: {args.subcase}')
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
    frame_ids = (
        'rows_neighbors',
        'rows_following',
        'rows_reversed',
        'range_neighbors',
        'groups_neighbors',
        'rows_exclude_current',
        'groups_exclude_group',
        'range_exclude_ties',
        'rows_exclude_no_others',
    )
    for frame_id, frame in zip(frame_ids, frames, strict=True):
        if args.subcase not in (None, 'unique_order_' + frame_id):
            continue
        spec='PARTITION BY active ORDER BY id '+frame
        sql='SELECT id,RANK() OVER w AS r,DENSE_RANK() OVER w AS d,ROW_NUMBER() OVER w AS n FROM business.items WINDOW w AS ('+spec+') ORDER BY id'
        expected=[[str(value) for value in row] for row in db.execute('SELECT id,RANK() OVER w,DENSE_RANK() OVER w,ROW_NUMBER() OVER w FROM read_parquet('+literal(typed)+') WINDOW w AS (PARTITION BY active ORDER BY id) ORDER BY id').fetchall()]
        assert query(sql)==expected,(sql,query(sql),expected)
        evidence.append(sql)
    for index in (0, 4, 5, 6, 7):
        if args.subcase not in (None, 'peer_order_' + frame_ids[index]):
            continue
        frame = frames[index]
        sql='SELECT id,RANK() OVER w,DENSE_RANK() OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST '+frame+') ORDER BY id'
        expected=[[str(value) for value in row] for row in db.execute('SELECT id,RANK() OVER w,DENSE_RANK() OVER w FROM read_parquet('+literal(typed)+') WINDOW w AS (PARTITION BY active ORDER BY label NULLS FIRST) ORDER BY id').fetchall()]
        assert query(sql)==expected,(sql,query(sql),expected)
        evidence.append(sql)
    if args.subcase in (None, 'prepared_ranking_ignores_frame_parameters'):
        query('PREPARE rank_frame_parameters(bigint,bigint) AS SELECT id,ROW_NUMBER() OVER(ORDER BY id ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING) FROM business.items ORDER BY id')
        for parameters in ['2,1','0,0','-1,1','NULL,NULL']:
            assert query('EXECUTE rank_frame_parameters('+parameters+')')==[[str(i),str(i+1)] for i in range(23)],parameters
        query('DEALLOCATE rank_frame_parameters')
    if args.subcase in (None, 'rank_and_range_sum'):
        # Ranking still ignores its frame; same-spec SUM uses the supported RANGE.
        sql='SELECT RANK() OVER w,SUM(id) OVER w FROM business.items WINDOW w AS (ORDER BY id '+frames[3]+')'
        wanted=[(str(i+1),str(sum(range(max(0,i-2),min(23,i+2))))) for i in range(23)]
        assert Counter(map(tuple,query(sql)))==Counter(wanted),sql;evidence.append(sql)
    for case_id, frame in (('rank_and_groups_sum', frames[4]), ('rank_and_excluded_rows_sum', frames[5])):
        if args.subcase not in (None, case_id):
            continue
        sql='SELECT id,RANK() OVER w,SUM(id) OVER w FROM business.items WINDOW w AS (ORDER BY id '+frame+') ORDER BY id'
        wanted=[[None if v is None else str(v) for v in row] for row in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
        assert query(sql)==wanted,sql;evidence.append(sql)
    if args.subcase in (None, 'ntile_ignores_frame'):
        sql='SELECT NTILE(2) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items'
        assert Counter(map(tuple,query(sql)))==Counter((str(1 if i<12 else 2),) for i in range(23)),sql;evidence.append(sql)
    if args.subcase in (None, 'constant_frame_error'):
        rank_frame_sql = 'SELECT RANK() OVER(ORDER BY id ROWS BETWEEN (1/0) PRECEDING AND CURRENT ROW) FROM business.items'
        assert query(rank_frame_sql+' LIMIT 0') == []
        rank_frame_error = native_baseline(rank_frame_sql)
        assert rank_frame_error['sqlstate']=='XX000' and rank_frame_error['message']=='out of range',rank_frame_error
    (root/'rank-frames-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_values':['2,1','0,0','-1,1','NULL,NULL'] if args.subcase in (None, 'prepared_ranking_ignores_frame_parameters') else [],'range_offset_results_checked':args.subcase in (None, 'rank_and_range_sum'),'mixed_group_exclusion':args.subcase in (None, 'rank_and_groups_sum', 'rank_and_excluded_rows_sum'),'constant_error_preserved':args.subcase in (None, 'constant_frame_error'),'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS resident pure ranking frames: '+str(len(evidence))+' SQL comparisons, peers, parameters and mixed-aggregate/error fences',flush=True)
    return

def run_resident_decimal_bindings(*, args, client, db, failed, query):
    if args.subcase is not None and args.subcase not in (
        'source_precision_and_scale', 'ordered_slice_preserves_decimal', 'null_price_filter',
        'decimal_aggregates', 'empty_decimal_aggregates', 'decimal_arithmetic', 'observed_projection_typmod',
        'numeric_projection_binding', 'decimal_sum_overflow', 'wrong_precision_restore', 'wrong_scale_restore',
        'unconstrained_numeric_restore',
    ):
        raise ValueError(f'unknown resident-decimal-bindings subcase: {args.subcase}')
    # Compare against the source's original precision and scale.
    expected_money=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row]
                    for row in db.execute('SELECT * FROM money').fetchall()]
    if args.subcase in (None, 'source_precision_and_scale'):
        actual_money=query('SELECT id,price,wide,fraction FROM business.money')
        assert Counter(map(tuple,actual_money))==Counter(map(tuple,expected_money)),(actual_money,expected_money)
    if args.subcase in (None, 'ordered_slice_preserves_decimal'):
        assert query('SELECT s.id,s.price,s.wide,s.fraction FROM (SELECT id,price,wide,fraction FROM business.money ORDER BY id LIMIT 3) s ORDER BY s.id')==sorted(expected_money,key=lambda row:int(row[0]))
    if args.subcase in (None, 'null_price_filter'):
        assert query('SELECT id FROM business.money WHERE price IS NULL')==[['3']]
    if args.subcase in (None, 'decimal_aggregates'):
        assert query('SELECT SUM(price),MIN(price),MAX(price),COUNT(price) FROM business.money')==[['12.33','-0.01','12.34','2']]
    if args.subcase in (None, 'empty_decimal_aggregates'):
        assert query('SELECT SUM(price),MIN(price),MAX(price),COUNT(price) FROM business.money WHERE id>10')==[[None,None,None,'0']]
    if args.subcase in (None, 'decimal_arithmetic'):
        assert query('SELECT price+1 AS value FROM business.money ORDER BY id')==[['13.34'],['0.99'],[None]]
    if args.subcase in (None, 'observed_projection_typmod'):
        # A plain projection uses local binding. A real outer cast must not
        # round the inner result, even when its target is NUMERIC(38,0).
        expr = "abs(price::numeric(8,2) + $1::numeric(4,3))"
        sql = f"SELECT {expr} AS exact, ({expr})::numeric(38,0) AS whole FROM business.money"
        from pg_native_query_checks import assert_composition
        # Inspect both computed nodes, not just the public RowDescription.
        probe = sql.replace("$1", "0.125")
        wire = query("SELECT pg_catalog.lemo_compile($$" + probe + "$$)")[0][0]
        nodes = [shlex.split(line) for line in assert_composition(wire) if line.startswith("expression ")]
        # Nodes are serialized in preorder. Check both ABS calls, the
        # binary child of each and the explicit parent of the second.
        calls = [i for i, node in enumerate(nodes) if node[-3] == 'abs']
        assert len(calls) == 2, nodes
        for i in calls:
            assert nodes[i][-1] == '1' and nodes[i + 1][-1] == '2', nodes
            assert nodes[i][2:6] == nodes[i + 1][2:6] == ['infer', '1', '10', '3'], nodes
        outer = nodes[calls[1] - 1]
        assert outer[2:5] == ['1', '38', '0'] and outer[-1] == '1', nodes
        statement = b"observed_projection\0"
        client.socket.sendall(packet(b'P', statement + sql.encode() + b'\0' + struct.pack('!HI', 1, 1700)) +
                              packet(b'D', b'S' + statement) + packet(b'S'))
        _, errors, description, _ = client.read_until(b'Z')
        assert not errors and description, (sql, errors)
        assert struct.unpack_from('!H', description)[0] == 2
        offset = 2
        for name, precision, scale in ((b'exact', 10, 3), (b'whole', 38, 0)):
            end = description.index(b'\0', offset)
            assert description[offset:end] == name, description
            _, _, oid, _, typmod, _ = struct.unpack_from('!IhIhiH', description, end + 1)
            assert (oid, typmod) == (1700, (precision << 16) + scale + 4), (name, oid, typmod)
            offset = end + 19
        for param, expected in (
            (b'0.125', [('12.465', '12'), ('0.115', '0'), (None, None)]),
            (b'-0.160', [('12.180', '12'), ('0.170', '0'), (None, None)]),
            (None, [(None, None)] * 3),
        ):
            value = struct.pack('!i', -1) if param is None else struct.pack('!i', len(param)) + param
            bind = b'\0' + statement + struct.pack('!HH', 0, 1) + value + struct.pack('!H', 0)
            client.socket.sendall(packet(b'B', bind) + packet(b'D', b'P\0') +
                                  packet(b'E', b'\0' + struct.pack('!I', 0)) + packet(b'S'))
            rows, errors, portal, _ = client.read_until(b'Z')
            assert not errors and portal == description, (param, errors, description, portal)
            assert Counter(map(tuple, rows)) == Counter(expected), (param, rows, expected)
        # Negation preserves its input typmod. A real subtraction still
        # binds two arguments, including a literal zero on the left.
        signed = ("SELECT -price, 0::numeric(8,2) - price::numeric(8,2), "
                  "CASE WHEN id=1 THEN -price ELSE price END FROM business.money ORDER BY id")
        rows, errors, description, _ = client.query(signed)
        assert not errors and description, (signed, errors)
        assert rows == [['-12.34', '-12.34', '-12.34'], ['0.01', '0.01', '-0.01'], [None] * 3], rows
        offset = 2
        for precision in (18, 9, 18):
            end = description.index(b'\0', offset)
            _, _, oid, _, typmod, _ = struct.unpack_from('!IhIhiH', description, end + 1)
            assert (oid, typmod) == (1700, (precision << 16) + 2 + 4), (oid, typmod, precision)
            offset = end + 19
    if args.subcase in (None, 'numeric_projection_binding'):
        projection = ("-price, price/2, id::real/2::real, (id/2)::real, "
                      "round(-price,1), trunc(price,1), floor(price), ceiling(price), "
                      "mod(price,2::numeric(18,2))")
        oracle = db.execute(f"SELECT {projection} FROM money")
        expected_types = [str(field[1]) for field in oracle.description]
        expected_rows = Counter(oracle.fetchall())
        # The same projections use local analysis without DISTINCT and
        # relational analysis with DISTINCT. The id quotient is unique.
        for modifier in ("", "DISTINCT "):
            sql = f"SELECT {modifier}{projection} FROM business.money"
            rows, errors, description, _ = client.query(sql)
            assert not errors and description, (sql, errors)
            assert struct.unpack_from('!H', description)[0] == len(expected_types), description
            offset = 2
            for typ in expected_types:
                end = description.index(b'\0', offset)
                _, _, oid, _, typmod, _ = struct.unpack_from('!IhIhiH', description, end + 1)
                if typ.startswith('DECIMAL('):
                    precision, scale = map(int, typ[8:-1].split(','))
                    expected = (1700, (precision << 16) + scale + 4)
                else:
                    expected = ({'FLOAT': 700, 'DOUBLE': 701}[typ], -1)
                assert (oid, typmod) == expected, (sql, typ, oid, typmod)
                offset = end + 19
            actual = Counter(tuple(None if value is None else Decimal(value) if typ.startswith('DECIMAL(')
                                   else float(value) for value, typ in zip(row, expected_types)) for row in rows)
            assert actual == expected_rows, (sql, actual, expected_rows)
    if args.subcase in (None, 'decimal_sum_overflow'):
        _,overflow_errors,_,_=client.query('SELECT SUM(wide) FROM business.money_overflow')
        assert overflow_errors, 'DECIMAL SUM overflow silently published a value'
    for case_id, typ in (
        ('wrong_precision_restore', 'numeric(19,2)'),
        ('wrong_scale_restore', 'numeric(18,3)'),
        ('unconstrained_numeric_restore', 'numeric'),
    ):
        if args.subcase not in (None, case_id):
            continue
        query('ALTER FOREIGN TABLE business.money ALTER COLUMN price TYPE '+typ)
        failed('SELECT id FROM business.money','0A000')
        query('ALTER FOREIGN TABLE business.money ALTER COLUMN price TYPE numeric(18,2)')
        restored = query('SELECT id,price,wide,fraction FROM business.money')
        assert Counter(map(tuple, restored)) == Counter(map(tuple, expected_money))
    return

def run_resident_pinned_queries(*, ROOT, args, db, literal, peer_endpoint, pin, q96_path, query, root, worker_endpoint):
    if args.subcase not in (None, 'q96_duplicates_and_null_join_keys', 'q19_original_source_types'):
        raise ValueError(f'unknown resident-pinned-queries subcase: {args.subcase}')
    if args.subcase in (None, 'q96_duplicates_and_null_join_keys'):
        q96=q96_path.read_text()
        expected_q96=[[str(v) for v in row] for row in db.execute(q96).fetchall()]
        assert expected_q96==[['2']] and query(q96)==expected_q96
        (root/'q96.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(q96)+')')[0][0])
    if args.subcase in (None, 'q19_original_source_types'):
        q19_path=ROOT/'scripts/tpcds/queries/q19.sql'
        assert hashlib.sha256(q19_path.read_bytes()).hexdigest()==pin['query_sha256']['q19.sql']
        q19=q19_path.read_text()
        expected_q19=[[None if v is None else str(v) for v in row] for row in db.execute(q19).fetchall()]
        assert expected_q19==[['42','brand','43','maker','49.36']],expected_q19
        assert query(q19)==expected_q19
        (root/'q19.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(q19)+')')[0][0])
        (root/'q19-acceptance.json').write_text(json.dumps({'sql_sha256':pin['query_sha256']['q19.sql'],'expected':expected_q19,'original_source_types':True,'partitions':3,'workers':[worker_endpoint,peer_endpoint]},indent=2)+'\n')
    if args.case == 'resident-pinned-queries':
        return
    return expected_q96

def run_resident_relations(*, args, client, db, literal, query, root, typed):
    from pg_resident_relations import run_relations
    run_relations(case=args.case, subcase=args.subcase, client=client, db=db, literal=literal, query=query, root=root, typed=typed)

def run_resident_values(*, args, client, db, failed, literal, native_baseline, native_oracle, pin, query, root, typed):
    from pg_resident_values import run_values
    run_values(subcase=args.subcase, client=client, db=db, failed=failed, literal=literal, native_baseline=native_baseline, native_oracle=native_oracle, pin=pin, query=query, root=root, typed=typed)

def run_resident_windows(*, args, client, db, failed, literal, pin, query, root, typed):
    from pg_resident_windows import run_windows
    run_windows(case=args.case, subcase=args.subcase, client=client, db=db, failed=failed, literal=literal, pin=pin, query=query, root=root, typed=typed)

def run_simple_case_nested(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'value_in_else', 'input_expression', 'null_when_skips_branch', 'earlier_when_skips_later_expression',
        'prefix_skips_error', 'rollup_input_expression', 'input_expression_cardinality', 'when_expression_cardinality',
        'else_branch_cardinality',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    for case_id, sql in (
        ('value_in_else', 'SELECT a.id,(SELECT CASE b.id WHEN 0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.id=b.id) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('input_expression', 'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.id=b.id) WHEN 0 THEN CAST(NULL AS INTEGER) ELSE b.id END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('null_when_skips_branch', 'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.id=b.id AND c.id<0) WHEN NULL THEN (SELECT c.amount FROM business.items c WHERE c.active=b.active) ELSE CAST(7 AS BIGINT) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('earlier_when_skips_later_expression', 'SELECT a.id,(SELECT CASE b.id WHEN b.id THEN b.id WHEN (SELECT c.id FROM business.items c WHERE c.active=b.active) THEN 0 ELSE -1 END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('prefix_skips_error', 'SELECT a.id,(SELECT CASE b.id WHEN 0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.active=b.active) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1'),
        ('rollup_input_expression', 'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.id=b.id) WHEN 0 THEN CAST(NULL AS INTEGER) ELSE b.id END FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
    ):
        if args.subcase not in (None, case_id):
            continue
        if case_id=='null_when_skips_branch':
            # Spark 4.0.1 SimplifyConditionals removes a NULL WHEN branch.
            # Its predicate cannot be true for any input, so its scalar plan
            # is absent before task-local computation. Independently compute
            # the surviving expression instead of inheriting DuckDB's eager
            # full-statement subquery flattening error for a discarded branch.
            check(sql,reference='SELECT a.id,CAST(7 AS BIGINT) FROM business.items a ORDER BY a.id')
            evidence[-1]['reference_basis']='Spark 4.0.1 SimplifyConditionals: NULL WHEN branch is unreachable'
        else:
            check(sql)
    failures=[]
    for case_id, sql in (
        ('input_expression_cardinality', 'SELECT a.id,(SELECT CASE (SELECT c.id FROM business.items c WHERE c.active=b.active) WHEN 0 THEN 0 ELSE 1 END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
        ('when_expression_cardinality', 'SELECT a.id,(SELECT CASE b.id WHEN (SELECT c.id FROM business.items c WHERE c.active=b.active) THEN 0 ELSE 1 END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
        ('else_branch_cardinality', 'SELECT a.id,(SELECT CASE b.id WHEN 0 THEN CAST(NULL AS BIGINT) ELSE (SELECT c.amount FROM business.items c WHERE c.active=b.active) END FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 2'),
    ):
        if args.subcase not in (None, case_id):
            continue
        rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
        failures.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
    (root/'simple-case-nested-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
    print('PASS simple CASE nested scalar '+str(len(evidence))+' native results and retained PG checks and '+str(len(failures))+' errors',flush=True);return

def run_typed_scalar(*, args, check, client, evidence, oracle_client, root):
    if args.subcase is not None and args.subcase not in (
        'uuid_projection', 'uuid_grouped', 'uuid_distinct', 'uuid_inline_cte_limit',
        'uuid_duplicate_cardinality', 'bytea_projection', 'bytea_grouped', 'bytea_distinct',
        'bytea_inline_cte_limit', 'bytea_duplicate_cardinality',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    cardinality=[]
    for kind,value in [('uuid',"'00000000-0000-0000-0000-000000000001'::uuid"),('bytea',"'abc'::bytea")]:
        source='(VALUES (1,'+value+'),(2,NULL::'+kind+')) b(k,v)'
        outer='(VALUES (1),(2),(3),(CAST(NULL AS INTEGER))) a(k)'
        if args.subcase in (None, kind + '_projection'):
            check('SELECT a.k,(SELECT b.v FROM '+source+' WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST')
        if args.subcase in (None, kind + '_grouped'):
            check('SELECT a.k,(SELECT b.v FROM '+source+' WHERE b.k=a.k) FROM '+outer+' GROUP BY a.k ORDER BY a.k NULLS FIRST')
        duplicate='(VALUES (1,'+value+'),(1,'+value+'),(2,NULL::'+kind+'),(2,NULL::'+kind+')) b(k,v)'
        if args.subcase in (None, kind + '_distinct'):
            check('SELECT a.k,(SELECT DISTINCT b.v FROM '+duplicate+' WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST')
        if args.subcase in (None, kind + '_inline_cte_limit'):
            check('WITH rhs AS (SELECT * FROM '+source+') SELECT a.k,(SELECT b.v FROM rhs b WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST LIMIT 3')
        if args.subcase in (None, kind + '_duplicate_cardinality'):
            sql='SELECT a.k,(SELECT b.v FROM '+duplicate+' WHERE b.k=a.k) FROM '+outer+' ORDER BY a.k NULLS FIRST'
            rows,errors,_,_=client.query(sql);expected,pg_errors,_,_=oracle_client.query(sql)
            assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].lower() and pg_errors and pg_errors[0]['C']=='21000',(sql,rows,errors,expected,pg_errors)
            cardinality.append({'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
    (root/'typed-scalar-acceptance.json').write_text(json.dumps({'queries':evidence,'cardinality_errors':cardinality},indent=2)+'\n')
    print('PASS typed scalar '+str(len(evidence))+' PG results and two cardinality errors',flush=True);return

def run_window_consumer_audit(*, ROOT, args, client, oracle_client, native_baseline, root):
    if args.subcase is not None and args.subcase not in (
        'filtered_stop', 'filtered_skipped_error', 'partitioned_stop',
    ):
        raise ValueError(f'unknown {args.case} subcase: {args.subcase}')
    probes=[
        ('filtered_stop','SELECT id,v FROM (SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1'),
        ('filtered_skipped_error','SELECT id,v FROM (SELECT id,LAG(id,CAST(100.0/id AS INTEGER),-1) OVER(ORDER BY id) v FROM business.items) s WHERE id>=1 ORDER BY id LIMIT 1'),
        ('partitioned_stop','SELECT id,LAG(id,CAST(0.0/(22-id) AS INTEGER),-1) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY active NULLS FIRST,id LIMIT 1'),
    ]
    results=[]
    for name,sql in probes:
        if args.subcase not in (None, name):
            continue
        record=native_baseline(sql)
        expected,pg_errors,_,_=oracle_client.query(sql.replace('business.items','items'))
        record.update(name=name,pg_expected=expected,pg_errors=pg_errors)
        results.append(record)
    (root/'window-consumer-audit.json').write_text(json.dumps({'baseline':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'probes':results},indent=2)+'\n')
    print('PASS native window consumer reference '+','.join(r['name'] for r in results),flush=True);return

def run_window_prefix(*, args, check, evidence, native_baseline, root):
    if args.subcase is not None and args.subcase not in (
        'lag_unneeded_offset_error', 'lead_unneeded_offset_error', 'lag_null_offset_skips_value_and_default', 'lead_unneeded_value',
        'lag_signed_offset', 'lag_zero_offset', 'lead_needed_prefix_values', 'lead_unneeded_default',
        'first_value_current_row', 'last_value_prior_row', 'nth_value_current_row', 'nth_invalid_index_outside_prefix',
        'nth_dynamic_index', 'nth_null_index', 'nth_empty_excluded_group', 'descending_sort_requires_error_row',
        'invalid_nth_index_with_empty_frame', 'offset_division_by_zero',
    ):
        raise ValueError(f'unknown window-prefix subcase: {args.subcase}')
    for case_id, sql in (
        ('lag_unneeded_offset_error', 'SELECT id,LAG(id,CASE WHEN id=22 THEN CAST(100.0/(id-id) AS INTEGER) ELSE 1 END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
        ('lead_unneeded_offset_error', 'SELECT id,LEAD(id,CASE WHEN id=22 THEN CAST(100.0/(id-id) AS INTEGER) ELSE 1 END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2 OFFSET 1'),
        ('lag_null_offset_skips_value_and_default', 'SELECT id,LAG(CAST(100.0/id AS INTEGER),CASE WHEN id=0 THEN NULL ELSE CAST(0.0/(id-22) AS INTEGER) END,MOD(id,0)) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
        ('lead_unneeded_value', 'SELECT id,LEAD(MOD(id,0),CAST(100.0/(id+1) AS INTEGER),id+10) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
        ('lag_signed_offset', 'SELECT id,LAG(id,CASE WHEN id=0 THEN CAST(-1.0 AS INTEGER) ELSE CAST(0.0/(id-22) AS INTEGER) END,-1) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
        ('lag_zero_offset', 'SELECT id,LAG(CAST(100.0/(22-id) AS INTEGER),0,-9) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
        ('lead_needed_prefix_values', 'SELECT id,LEAD(CAST(100.0/(22-id) AS INTEGER),1,-9) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2 OFFSET 1'),
        ('lead_unneeded_default', 'SELECT id,LEAD(id,1,CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id LIMIT 2'),
        ('first_value_current_row', 'SELECT id,FIRST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2'),
        ('last_value_prior_row', 'SELECT id,LAST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2 OFFSET 1'),
        ('nth_value_current_row', 'SELECT id,NTH_VALUE(CAST(100.0/(22-id) AS INTEGER),1) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2'),
        ('nth_invalid_index_outside_prefix', 'SELECT id,NTH_VALUE(id,CASE WHEN id=22 THEN 0 ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2'),
        ('nth_dynamic_index', 'SELECT id,NTH_VALUE(id,CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2'),
        ('nth_null_index', 'SELECT id,NTH_VALUE(CAST(100.0/id AS INTEGER),CASE WHEN id=0 THEN NULL ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2'),
        ('nth_empty_excluded_group', 'SELECT id,NTH_VALUE(MOD(id,0),CASE WHEN id=22 THEN 0 ELSE 1 END) OVER(ORDER BY id GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) FROM business.items ORDER BY id LIMIT 2'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
    sort_error = nth_error = offset_error = None
    if args.subcase in (None, 'descending_sort_requires_error_row'):
        sql='SELECT id,LAG(CAST(100.0/(22-id) AS INTEGER),0,-9) OVER(ORDER BY id) FROM business.items ORDER BY id DESC LIMIT 2'
        sort_error=native_baseline(sql)
    if args.subcase in (None, 'invalid_nth_index_with_empty_frame'):
        sql='SELECT NTH_VALUE(id,CASE WHEN id=0 THEN 0 ELSE 1 END) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM business.items LIMIT 1'
        nth_error=native_baseline(sql)
    if args.subcase in (None, 'offset_division_by_zero'):
        sql='SELECT LAG(id,CAST(100.0/id AS INTEGER),-1) OVER(ORDER BY id) FROM business.items LIMIT 1'
        offset_error=native_baseline(sql)
    (root/'window-prefix-acceptance.json').write_text(json.dumps({'queries':evidence,'error':sort_error,'nth_error':nth_error,'offset_error':offset_error},indent=2)+'\n')
    print('PASS window value/default prefix demand',flush=True);return
