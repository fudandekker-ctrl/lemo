"""Resident PG windows scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import hashlib
ROOT = Path(__file__).resolve().parents[1]

def run_windows(*, case, client, db, failed, literal, pin, query, root, typed):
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
    if case in ('rank-window','mixed-window'):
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
    if case in ('window-aggregate','cumulative-window','rows-frame'):
        print('PASS focused resident whole/cumulative ROWS/RANGE/statistical windows and original Q51: SUM/COUNT/MIN/MAX/AVG and ABS, NULL/empty/duplicates, types/overflow, nested scopes, frames, original nonempty Q12/Q63',root);return
