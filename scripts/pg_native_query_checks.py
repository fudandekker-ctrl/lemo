"""Shared native query codec, Explain and pinned-oracle checks; no scenario execution."""
from collections import Counter
from decimal import Decimal, InvalidOperation
import json
import math
import shlex

# These are oracle column types, never inferred from the observed text.
_INTEGER_TYPES = {'TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT',
                  'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'UHUGEINT'}
_FLOAT_TYPES = {'FLOAT', 'REAL', 'DOUBLE'}
_FLOAT_REL_TOL = 1e-9
_FLOAT_ABS_TOL = 1e-10


def assert_native_numeric_bag(observed, reference, column_types):
    """Compare numeric row bags exactly except for explicitly floating columns."""
    types = [str(kind).upper() for kind in column_types]
    assert all(kind in _INTEGER_TYPES | _FLOAT_TYPES | {'BOOLEAN'} or kind.startswith('DECIMAL(')
               for kind in types), ('unsupported numeric oracle type', types)
    floating = [index for index, kind in enumerate(types) if kind in _FLOAT_TYPES]

    def cell(value, kind):
        if value is None:
            return None
        if kind == 'BOOLEAN':
            if isinstance(value, bool):
                return value
            assert value in ('t', 'f'), ('invalid boolean result', value)
            return value == 't'
        if kind in _INTEGER_TYPES:
            return int(str(value))
        if kind.startswith('DECIMAL('):
            parsed = Decimal(str(value))
            assert parsed.is_finite(), ('nonfinite decimal result', value)
            return parsed
        parsed = float(value)
        return 'nan' if math.isnan(parsed) else parsed

    def rows(values):
        parsed = []
        for row in values:
            assert len(row) == len(types), ('numeric oracle row width', row, types)
            try:
                parsed.append(tuple(cell(value, kind) for value, kind in zip(row, types)))
            except (ValueError, TypeError, InvalidOperation) as error:
                raise AssertionError(('invalid numeric result', row, types)) from error
        return parsed

    left, right = rows(observed), rows(reference)
    assert len(left) == len(right), ('numeric oracle row count', left, right)
    if Counter(left) == Counter(right):
        return
    assert floating, ('exact numeric bags differ', left, right)

    # Exact fields and floating NULL/NaN positions must agree before any
    # tolerance matching. No float sort is used, so NaN has no ordering role.
    def key(row):
        return tuple(('float', value is None, value == 'nan') if index in floating
                     else ('exact', value) for index, value in enumerate(row))

    def groups(values):
        result = {}
        for row in values:
            result.setdefault(key(row), []).append(row)
        return result

    left_groups, right_groups = groups(left), groups(right)
    assert left_groups.keys() == right_groups.keys(), ('numeric oracle groups differ', left, right)
    for group, actual in left_groups.items():
        expected = right_groups[group]
        assert len(actual) == len(expected), ('numeric oracle multiplicity', actual, expected)
        if Counter(actual) == Counter(expected):
            continue
        # isclose is not transitive: neither sorted zip, greedy matching nor
        # cancelling equal rows first preserves the existence of a bag match.
        # Find an augmenting path for each row; iterative BFS avoids a Python
        # recursion-depth limit. This helper is for small oracle fixtures.
        matched = [None] * len(expected)
        paired = [None] * len(actual)
        for origin in range(len(actual)):
            queue, seen_left, parent = [origin], {origin}, {}
            endpoint = None
            for current in queue:
                for target, candidate in enumerate(expected):
                    if target in parent:
                        continue
                    if not all(actual[current][index] == candidate[index] or
                               (actual[current][index] not in (None, 'nan') and
                                candidate[index] not in (None, 'nan') and
                                math.isclose(actual[current][index], candidate[index],
                                             rel_tol=_FLOAT_REL_TOL, abs_tol=_FLOAT_ABS_TOL))
                               for index in floating):
                        continue
                    parent[target] = current
                    previous = matched[target]
                    if previous is None:
                        endpoint = target
                        break
                    if previous not in seen_left:
                        seen_left.add(previous)
                        queue.append(previous)
                if endpoint is not None:
                    break
            assert endpoint is not None, ('floating numeric bags differ', actual, expected)
            while endpoint is not None:
                current = parent[endpoint]
                previous = paired[current]
                matched[endpoint], paired[current] = current, endpoint
                endpoint = previous


def assert_native_explain(physical):
    """E2E owns the public native path, not the optimizer's Stage layout."""
    assert physical.startswith('planning_path native\nfallback disabled'),physical
    assert 'LEMO_PLAN 1\n' in physical and ' native_fragment\n' in physical,physical
    assert ' local_plan' not in physical,physical

def make_checks(*, query, db, file, native_files, root, explain_native, literal):
    sql='SELECT l.user_id AS "Key",r.amount AS "value" FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<100 AND (r.amount IS NOT NULL OR l.amount IS NULL)'
    expected=[[None if value is None else str(value) for value in row] for row in db.execute(sql.replace('business.orders',"read_parquet("+literal(file)+")")).fetchall()]

    def assert_composition(wire):
        envelope=shlex.split(wire)
        assert len(envelope)==2 and envelope[0]=='LEMO_NATIVE_QUERY',wire[:100]
        lines=envelope[1].splitlines()
        assert lines and lines[0]=='LEMO_NATIVE_COMPOSITION' and lines[-1]=='end',lines[:2]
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
        return {key:int(value) for key,value in (item.split('=') for item in query('SELECT lemo_execution_stats()')[0][0].split())}

    def distributed_explain(body,analyze=False,join_strategy=None,*,pending_range=False):
        if join_strategy is not None:
            assert not analyze and join_strategy=='shuffle'
            bound=root/'native-explicit-strategy.bound'
            bound.write_text(query('SELECT lemo_compile('+literal(body)+')')[0][0])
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
        if pending_range:
            assert not analyze and physical.startswith('planning_path native\nfallback disabled'),physical
            assert 'range_boundaries pending execution-time sampling' in physical,physical
            assert 'Exchange RangePartitioning' in physical and 'LEMO_PLAN 1\n' not in physical,physical
        else:
            assert_native_explain(physical)
        assert 'worker_capabilities not_checked' in physical,physical
        after=native_stats()
        assert after['portal_starts']==before['portal_starts']+(1 if analyze else 0),(before,after)
        assert after['executor_entries']==0 and after['custom_scan_plans']==0,after
        if analyze:assert properties['Actual Rows']==len(expected),document
        return physical

    def native_reference(body,values=None):
        oracle_body=body.replace('business.orders',"read_parquet("+literal(file)+")")
        for name,path in native_files.items():oracle_body=oracle_body.replace('business.'+name,"read_parquet("+literal(path)+")")
        result=db.execute(oracle_body,values or [])
        types=[str(field[1]) for field in result.description]
        return types,result.fetchall()

    def native_expected(body,values=None):
        _,rows=native_reference(body,values)
        return Counter(tuple(None if value is None else ('t' if value else 'f') if isinstance(value,bool) else str(value) for value in row) for row in rows)

    def numeric_bag(rows):
        return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)

    def native_ordered_expected(body,values=None):
        oracle_body=body.replace('business.orders',"read_parquet("+literal(file)+")")
        for name,path in native_files.items():oracle_body=oracle_body.replace('business.'+name,"read_parquet("+literal(path)+")")
        return [tuple(None if value is None else Decimal(str(value)) for value in row) for row in db.execute(oracle_body,values or []).fetchall()]

    def native_advanced_check(body,values=None,actual=None):
        types,reference=native_reference(body,values)
        observed=query(body) if actual is None else actual
        try:
            assert_native_numeric_bag(observed,reference,types)
        except AssertionError as error:
            raise AssertionError((body,types,observed,reference)) from error

    return (assert_composition, native_stats, distributed_explain, native_expected, numeric_bag, native_ordered_expected, native_advanced_check, sql, expected)
