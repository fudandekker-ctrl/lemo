"""Resident PG relations scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import json
from pg_resident_comparison import equal_cell

def run_relations(*, case, db, literal, query, root, typed):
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
    if case=='set-operations':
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
    if case=='outer-joins':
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

    (root/'relations-acceptance.json').write_text(json.dumps({'ordered_queries':operator_queries,'union_queries':union_queries},indent=2)+'\n')
