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




def run_probe_and_describe(*, root, ROOT, run, deps, query, head, failed, insert, empty_registry, client, show_write_operation):
    import shutil
    import struct
    from test_pg_custom_scan import packet
    probe = root / 'portal-probe'
    probe.mkdir()
    shutil.copy2(ROOT / 'modules/frontend/postgres/tests/pg_portal_probe.c', probe / 'lemo_portal_probe.c')
    (probe / 'Makefile').write_text('MODULES = lemo_portal_probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
    run(['make', '-C', probe, 'PG_CONFIG=' + str(deps / 'install/bin/pg_config')])
    quote = lambda value: "'" + str(value).replace("'", "''") + "'"
    query('CREATE FUNCTION pg_catalog.lemo_insert_probe(text,boolean) RETURNS boolean AS ' +
          quote(probe / 'lemo_portal_probe') + ",'lemo_portal_probe' LANGUAGE C STRICT")
    assert query('SELECT pg_catalog.lemo_insert_probe(' + quote(insert) + ',false)') == [['t']]
    query('DROP FUNCTION pg_catalog.lemo_insert_probe(text,boolean)')
    assert query('SELECT COUNT(*) FROM business.orders') == [['0']]
    revision = head()
    query('EXPLAIN ' + insert)
    assert head() == revision
    failed('EXPLAIN ANALYZE ' + insert, '0A000')
    # Bind/Describe a write Portal, then close it: no Task or transaction.
    client.socket.sendall(packet(b'P', b'pending\0' + insert.encode() + b'\0' + struct.pack('!H', 0)) +
                          packet(b'B', b'pending_portal\0pending\0' + struct.pack('!HHH', 0, 0, 0)) +
                          packet(b'D', b'Ppending_portal\0') + packet(b'S'))
    rows, errors, description, _ = client.read_until(b'Z')
    assert not errors and not rows and description is None, errors
    assert head() == revision
    empty_registry()
    client.socket.sendall(packet(b'C', b'Ppending_portal\0') + packet(b'S'))
    client.read_until(b'Z')
    assert query(show_write_operation) == [['']]


def run_constraint_and_trigger_rejection(*, case, head, query, failed, insert, revision):
    if case:
        revision = head()
    query('ALTER FOREIGN TABLE business.orders ADD CONSTRAINT positive_amount CHECK (amount>0)')
    failed(insert, '0A000')
    query('ALTER FOREIGN TABLE business.orders DROP CONSTRAINT positive_amount')
    query("CREATE FUNCTION public.reject_native_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'must never run'; END $$")
    query('CREATE TRIGGER native_guard BEFORE INSERT ON business.orders FOR EACH ROW EXECUTE FUNCTION public.reject_native_trigger()')
    failed(insert, '0A000')
    query('DROP TRIGGER native_guard ON business.orders; DROP FUNCTION public.reject_native_trigger()')
    assert head() == revision
