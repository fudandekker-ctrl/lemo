"""Resident PG values scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import hashlib
import json
import math
from pg_resident_comparison import equal_cell
ROOT = Path(__file__).resolve().parents[1]

def check_basic_select(query, root):
    cases = [
        ("constant", "SELECT 1 AS n", [["1"]]),
        ("typed_null", "SELECT CAST(NULL AS INTEGER) AS n", [[None]]),
        ("values", "VALUES (1)", [["1"]]),
        ("projection", "SELECT user_id AS id FROM orders WHERE user_id=1", [["1"]]),
        ("empty_result", "SELECT user_id FROM orders WHERE user_id<0", []),
        ("addition", "SELECT user_id+2 FROM orders WHERE user_id=1", [["3"]]),
        ("subtraction", "SELECT user_id-2 FROM orders WHERE user_id=1", [["-1"]]),
        ("multiplication", "SELECT user_id*2 FROM orders WHERE user_id=1", [["2"]]),
        ("division", "SELECT user_id/2 FROM orders WHERE user_id=1", [["0.5"]]),
        ("equal", "SELECT user_id=1 FROM orders WHERE user_id=1", [["t"]]),
        ("not_equal", "SELECT user_id<>2 FROM orders WHERE user_id=1", [["t"]]),
        ("less_than", "SELECT user_id<2 FROM orders WHERE user_id=1", [["t"]]),
        ("less_than_or_equal", "SELECT user_id<=1 FROM orders WHERE user_id=1", [["t"]]),
        ("greater_than", "SELECT user_id>0 FROM orders WHERE user_id=1", [["t"]]),
        ("greater_than_or_equal", "SELECT user_id>=1 FROM orders WHERE user_id=1", [["t"]]),
        ("and", "SELECT user_id=1 AND user_id<2 FROM orders WHERE user_id=1", [["t"]]),
        ("or", "SELECT user_id=0 OR user_id=1 FROM orders WHERE user_id=1", [["t"]]),
        ("not", "SELECT NOT (user_id=0) FROM orders WHERE user_id=1", [["t"]]),
        ("is_null", "SELECT amount IS NULL FROM orders WHERE user_id=0", [["t"]]),
        ("is_not_null", "SELECT user_id IS NOT NULL FROM orders WHERE user_id=1", [["t"]]),
        ("is_true", "SELECT (user_id=1) IS TRUE FROM orders WHERE user_id=1", [["t"]]),
        ("is_false", "SELECT (user_id=0) IS FALSE FROM orders WHERE user_id=1", [["t"]]),
        ("is_unknown", "SELECT (amount=0) IS UNKNOWN FROM orders WHERE user_id=0", [["t"]]),
        ("is_not_unknown", "SELECT (amount=0) IS NOT UNKNOWN FROM orders WHERE user_id=0", [["f"]]),
        ("is_not_true", "SELECT (amount=0) IS NOT TRUE FROM orders WHERE user_id=0", [["t"]]),
        ("is_not_false", "SELECT (amount=0) IS NOT FALSE FROM orders WHERE user_id=0", [["t"]]),
        ("is_distinct", "SELECT user_id IS DISTINCT FROM NULL FROM orders WHERE user_id=1", [["t"]]),
        ("is_not_distinct", "SELECT user_id IS NOT DISTINCT FROM 1 FROM orders WHERE user_id=1", [["t"]]),
        ("cast", "SELECT CAST(user_id AS INTEGER) FROM orders WHERE user_id=1", [["1"]]),
        ("case", "SELECT CASE WHEN user_id=1 THEN 7 ELSE 9 END FROM orders WHERE user_id=1", [["7"]]),
        ("coalesce", "SELECT COALESCE(NULL,user_id) FROM orders WHERE user_id=1", [["1"]]),
        ("in", "SELECT user_id IN (1,2) FROM orders WHERE user_id=1", [["t"]]),
        ("not_in", "SELECT user_id NOT IN (2,3) FROM orders WHERE user_id=1", [["t"]]),
    ]
    for name, sql, expected in cases:
        actual = query(sql)
        assert actual == expected, (name, sql, actual, expected)
    evidence = [{"case": name, "sql": sql, "rows": expected} for name, sql, expected in cases]
    (root / "basic-select-acceptance.json").write_text(json.dumps(evidence, indent=2) + "\n")


def run_values(*, client, db, failed, literal, native_baseline, native_oracle, pin, query, root, typed):
    check_basic_select(query, root)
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
    (root/'q71-acceptance.json').write_text(json.dumps({'sql_sha256':pin['query_sha256']['q71.sql'],'rows':expected_q71,'source_types':'original pinned schemas','workers':2,'partitions':3,'union_queries_owner':'pg_resident_relations'},indent=2)+'\n')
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
