"""Same-file DuckDB oracle. Comparison is performed on the operator host."""
import hashlib
import json
from pathlib import Path
import threading
import time
import traceback
from decimal import Decimal
import duckdb
import _duckdb
from order_keys import order_keys

P = Path('/work')


def main():
    config = json.loads((P / 'run.json').read_text())
    assert duckdb.__version__ == '2.0.0'
    assert hashlib.sha256(Path(_duckdb.__file__).read_bytes()).hexdigest() == config['oracle_module_sha256']
    connection = duckdb.connect()
    connection.execute("SET threads=16; SET memory_limit='32GB'; SET default_null_order='NULLS_LAST_ON_ASC_FIRST_ON_DESC'; SET temp_directory='/work/oracle/temp'")
    literal = lambda v: "'" + str(v).replace("'", "''") + "'"
    for table in config['manifest']['tables']:
        paths = [str(P / 'dataset' / f['file']) for f in table['files']]
        connection.execute('CREATE VIEW "' + table['name'] + '" AS SELECT * FROM read_parquet([' + ','.join(map(literal, paths)) + '])')
    for q in config.get('queries', range(1, 100)):
        sql = (P / 'dataset/queries' / ('q%02d.sql' % q)).read_text()
        start = time.perf_counter()
        timer = threading.Timer(300, connection.interrupt)
        timer.start()
        try:
            result = connection.execute(sql)
            names = [v[0] for v in result.description]
            types = [str(v[1]) for v in result.description]
            cell = lambda v: None if v is None else 't' if v is True else 'f' if v is False else format(v, 'f') if isinstance(v, Decimal) else str(v)
            rows = [[cell(v) for v in row] for row in result.fetchall()]
            record = {'query': q, 'status': 'succeeded', 'types': types, 'names': names, 'rows': rows}
        except Exception as error:
            record = {'query': q, 'status': 'failed', 'error': str(error)}
        finally:
            timer.cancel()
            timer.join()
        record['seconds'] = time.perf_counter() - start
        if record['status'] == 'succeeded':
            ast = json.loads(connection.execute('SELECT json_serialize_sql(?)', [sql]).fetchone()[0])
            node = ast['statements'][0]['node']
            orders = [v for m in node.get('modifiers', []) if m['type'] == 'ORDER_MODIFIER' for v in m.get('orders', [])]
            record['ordered'] = bool(orders)
            record['order_keys'] = order_keys(node, names, orders)
        (P / 'oracle' / ('q%d.json' % q)).write_text(json.dumps(record, ensure_ascii=False))
    connection.close()
    (P / 'oracle.done').write_text('complete')


if __name__ == '__main__':
    try:
        main()
    except BaseException:
        (P / 'harness-error').write_text(traceback.format_exc())
        raise
