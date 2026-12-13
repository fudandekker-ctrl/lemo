"""Original Internal read/admission assertions for isolated and shared fixtures."""
from collections import Counter
import json
import duckdb


def run_grouped_source_reads(*, query, source, source_second):
    assert Counter(map(tuple, query('SELECT user_id,SUM(amount) FROM business.input GROUP BY user_id'))) == Counter([
        ('1', '10'), ('2', None), (None, '30')])
    grouped_join = ('SELECT l.user_id,COUNT(*) FROM business.input l '
                    'JOIN business.other r ON l.user_id=r.user_id GROUP BY l.user_id')
    with duckdb.connect() as reference:
        reference.execute('CREATE SCHEMA business')
        paths = [str(source), str(source_second)]
        reference.execute('CREATE TABLE business.input AS SELECT * FROM read_parquet(?)', [paths])
        reference.execute('CREATE VIEW business.other AS SELECT * FROM business.input')
        expected_join = Counter((str(key), str(count)) for key, count in
                                reference.execute(grouped_join).fetchall())
    actual_join = Counter(map(tuple, query(grouped_join)))
    assert actual_join == expected_join, (grouped_join, actual_join, expected_join)


def run_read_only_explain(*, query, show_write_operation, head, insert, empty_registry, failed):
    assert query(show_write_operation) == [['']]
    # EXPLAIN plans the current INSERT input without publishing a write.
    before_explain = head()
    explain = json.loads(query('EXPLAIN (FORMAT JSON) ' + insert)[0][0])[0]
    assert explain['Planning Path'] == 'native', explain
    assert explain['Planning Scope'] == 'INSERT source query', explain
    assert 'planning_path native' in explain['Distributed Plan'] and 'stage ' in explain['Distributed Plan'], explain
    assert head() == before_explain
    empty_registry()
    failed('EXPLAIN ANALYZE ' + insert, '0A000')
    assert head() == before_explain


def run_unsupported_write_syntax(*, case, head, failed, insert, oracle, expected, client):
    revision = head()
    failed(insert + '; SELECT 1', '25006')
    assert head() == revision
    for clause in ('OVERRIDING SYSTEM VALUE', 'OVERRIDING USER VALUE'):
        sql = insert.replace(' SELECT ', f' {clause} SELECT ', 1)
        failed(sql, '0A000')
        assert head() == revision and oracle() == expected, sql
    for clause in (
        'RETURNING *',
        'WHERE FALSE RETURNING *',
        'RETURNING user_id',
        'RETURNING amount + 1 AS next_amount',
        'ON CONFLICT DO NOTHING',
        'ON CONFLICT (user_id) DO NOTHING',
        'ON CONFLICT (user_id) DO UPDATE SET amount = EXCLUDED.amount',
    ):
        sql = f'{insert} {clause}'
        rows, errors, description, _ = client.query(sql)
        assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
        assert not rows and description is None and client.tags == [], (sql, rows, client.tags)
        assert head() == revision and oracle() == expected, sql
    for sql in ['INSERT INTO business.orders VALUES (1,2)',
                'UPDATE business.orders SET amount=1', 'DELETE FROM business.orders',
                'INSERT INTO business.input SELECT user_id,amount FROM business.orders']:
        failed(sql, '0A000')
        assert head() == revision
    return revision


def run_explicit_transaction_rejection(*, case, head, query, failed, insert, revision):
    if case:
        revision = head()
    for begin in ['BEGIN', 'BEGIN READ ONLY']:
        query(begin)
        failed(insert, '25006')
        query('ROLLBACK')
        assert head() == revision


