"""Native PG joins scenarios, independent of other scenario sessions."""
from decimal import Decimal
import shlex

def run_joins(*, assert_composition, distributed_explain, failed, literal, native_expected, native_files, native_ordered_expected, numeric_bag, query):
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
    assert query('EXECUTE native_left(FALSE)')
    assert_eliminated_outer(distributed_explain('EXECUTE native_left(FALSE)'),ordered=True)
    query('SET plan_cache_mode=auto')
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
        assert query('EXECUTE '+prepared_name+'(TRUE)')
        assert 'planning_path native' in distributed_explain('EXECUTE '+prepared_name+'(FALSE)')
        query('SET plan_cache_mode=auto')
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
            complete_join_actual=query('EXECUTE '+complete_join_name+'(0,TRUE)')
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==native_ordered_expected(complete_join_parameter,[0,True]),(complete_join_cache,complete_join_actual)
            complete_join_cached_physical=distributed_explain('EXECUTE '+complete_join_name+'(0,TRUE)')
            assert 'scope 0' in complete_join_cached_physical and ('Gather' in complete_join_cached_physical or 'kind 2 buckets 1' in complete_join_cached_physical),complete_join_cached_physical
        query('SET plan_cache_mode=auto')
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
    assert distributed_explain('EXECUTE native_multi(TRUE,5,2)')==multi_cache
    assert query('EXECUTE native_multi(TRUE,5,2)')
    query('SET plan_cache_mode=auto')
    query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.orders TO cspark_reader')
    query('RESET ROLE; REVOKE SELECT ON business.orders FROM cspark_reader; SET ROLE cspark_reader')
    failed('EXECUTE native_left(TRUE)','42501')
    failed('EXPLAIN EXECUTE native_left(TRUE)','42501')
    failed('EXECUTE native_right(TRUE)','42501')
    failed('EXPLAIN EXECUTE native_full(TRUE)','42501')
    failed('EXECUTE native_multi(TRUE,5,2)','42501')
    failed('EXPLAIN EXECUTE native_multi(TRUE,5,2)','42501')
    query('RESET ROLE; GRANT SELECT ON business.orders TO cspark_reader')
