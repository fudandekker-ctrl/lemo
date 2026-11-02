"""Shared native query codec, Explain and pinned-oracle checks; no scenario execution."""
from collections import Counter
from decimal import Decimal
import json
import math
import shlex

def assert_native_explain(physical):
    """E2E owns the public native path, not the optimizer's Stage layout."""
    assert physical.startswith('planning_path native\nfallback disabled'),physical
    assert 'CSPARK_PLAN 1\n' in physical and ' native_fragment\n' in physical,physical
    assert ' local_plan' not in physical,physical

def make_checks(*, query, db, file, native_files, root, explain_native, literal):
    sql='SELECT l.user_id AS "Key",r.amount AS "value" FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<100 AND (r.amount IS NOT NULL OR l.amount IS NULL)'
    expected=[[None if value is None else str(value) for value in row] for row in db.execute(sql.replace('business.orders',"read_parquet("+literal(file)+")")).fetchall()]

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

    def native_stats():
        return {key:int(value) for key,value in (item.split('=') for item in query('SELECT cspark_execution_stats()')[0][0].split())}

    def distributed_explain(body,analyze=False,join_strategy=None):
        if join_strategy is not None:
            assert not analyze and join_strategy=='shuffle'
            bound=root/'native-explicit-strategy.bound'
            bound.write_text(query('SELECT cspark_compile('+literal(body)+')')[0][0])
            command=['--native-query',bound,'--shared-table','orders='+str(file),'--partitions','5','--join-strategy',join_strategy]
            for name,path in native_files.items():command.extend(['--shared-table',name+'='+str(path)])
            physical=explain_native(command)
            assert_native_explain(physical)
            return physical
        before=native_stats()
        document=json.loads(query('EXPLAIN (FORMAT JSON'+(', ANALYZE' if analyze else '')+') '+body)[0][0])
        properties=document[0]
        assert properties['Planning Path']=='native' and properties['Fallback'].startswith('disabled'),document
        physical=properties['Distributed Plan']
        assert_native_explain(physical)
        assert 'worker_capabilities not_checked' in physical,physical
        after=native_stats()
        assert after['portal_starts']==before['portal_starts']+(1 if analyze else 0),(before,after)
        assert after['executor_entries']==0 and after['custom_scan_plans']==0,after
        if analyze:assert properties['Actual Rows']==len(expected),document
        return physical

    def native_expected(body,values=None):
        oracle_body=body.replace('business.orders',"read_parquet("+literal(file)+")")
        for name,path in native_files.items():oracle_body=oracle_body.replace('business.'+name,"read_parquet("+literal(path)+")")
        rows=db.execute(oracle_body,values or []).fetchall()
        return Counter(tuple(None if value is None else ('t' if value else 'f') if isinstance(value,bool) else str(value) for value in row) for row in rows)

    def numeric_bag(rows):
        return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)

    def native_ordered_expected(body,values=None):
        oracle_body=body.replace('business.orders',"read_parquet("+literal(file)+")")
        for name,path in native_files.items():oracle_body=oracle_body.replace('business.'+name,"read_parquet("+literal(path)+")")
        return [tuple(None if value is None else Decimal(str(value)) for value in row) for row in db.execute(oracle_body,values or []).fetchall()]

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

    return (assert_composition, native_stats, distributed_explain, native_expected, numeric_bag, native_ordered_expected, native_advanced_rows, native_advanced_check, sql, expected)
