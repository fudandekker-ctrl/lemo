"""Original Catalog RPC/mapping/result assertions shared by both fixture paths."""
import threading
import time
from test_pg_custom_scan import packet


def run_catalog_extra_case(case, *, client, query, proxy, empty_registry):
    if case == 'lost_submit_reply':
        mark=proxy.arm('submit_cursor_plan');_,errors,_,_=client.query('SELECT SUM(amount) AS total FROM business.lake')
        assert errors and errors[0]['C']=='08006',errors
        submits=proxy.matching(mark,'submit_cursor_plan');assert len(submits)==1,submits
        assert not proxy.matching(mark,'wait_query') and not proxy.matching(mark,'query_status') and not proxy.matching(mark,'cancel') and not proxy.matching(mark,'release')
        empty_registry()
        # An explicit retry is a new query and can complete normally.
        assert query('SELECT SUM(amount) AS total FROM business.lake')==[['99']]
    elif case == 'lost_wait_reply':
        mark=proxy.arm('wait_query');assert query('SELECT SUM(amount) AS total FROM business.lake')==[['99']]
        observations=proxy.matching(mark,'wait_query')
        assert len(observations)>=2 and observations[0][1]==observations[1][1],observations
        assert len(proxy.matching(mark,'submit_cursor_plan'))==1
    elif case == 'lost_fetch_reply':
        mark=proxy.arm('fetch_batch');assert query('SELECT amount,key,label FROM business.lake')==[['99','9','new']]
        batches=[entry for entry in proxy.matching(mark,'fetch_batch') if not entry[2].startswith(b'fixture-pending')];assert len(batches)>=2 and batches[0][1]==batches[1][1] and batches[0][2]==batches[1][2]
        with proxy.lock:
            cleanup = [kind for kind, _, _ in proxy.requests[mark:] if kind in ('cancel', 'close_result', 'release')]
        assert cleanup == ['close_result', 'release'], cleanup
        empty_registry()
    elif case == 'cancel_during_submit':
        accepted=threading.Event();release=threading.Event()
        def hold_response():accepted.set();assert release.wait(3)
        with proxy.lock:proxy.callback_kind='submit_cursor_plan';proxy.callback=hold_response
        mark=proxy.arm('submit_cursor_plan')
        client.socket.sendall(packet(b'Q',b'SELECT COUNT(*) AS n FROM business.lake\0'))
        assert accepted.wait(3);client.cancel();time.sleep(.05);release.set()
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors;empty_registry()
        assert len(proxy.matching(mark,'submit_cursor_plan'))==1
    elif case == 'cancel_during_fetch':
        completed=threading.Event();release=threading.Event()
        def hold_batch():completed.set();assert release.wait(3)
        with proxy.lock:proxy.callback_kind='fetch_batch';proxy.callback=hold_batch
        client.socket.sendall(packet(b'Q',b'SELECT amount FROM business.lake\0'))
        assert completed.wait(3);client.cancel();time.sleep(.05);release.set()
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors;empty_registry()
        with proxy.lock:proxy.callback_kind='read_context'
    elif case == 'rename_and_move_mapping':
        relation_id = query("SELECT 'business.lake'::regclass::oid")
        query('CREATE SCHEMA catalog_move')
        query('ALTER FOREIGN TABLE business.lake RENAME TO lake_renamed')
        try:
            rows, errors, _, _ = client.query('SELECT title FROM business.lake')
            assert not rows and [error['C'] for error in errors] == ['42P01'], (rows, errors)
            assert query("SELECT 'business.lake_renamed'::regclass::oid") == relation_id
            assert query('SELECT key,title FROM business.lake_renamed') == [['7', 'renamed']]
            query('ALTER FOREIGN TABLE business.lake_renamed SET SCHEMA catalog_move')
            try:
                assert query("SELECT to_regclass('business.lake_renamed') IS NULL") == [['t']]
                assert query("SELECT 'catalog_move.lake_renamed'::regclass::oid") == relation_id
                assert query('SELECT key,title FROM catalog_move.lake_renamed') == [['7', 'renamed']]
            finally:
                query('ALTER FOREIGN TABLE catalog_move.lake_renamed SET SCHEMA business')
        finally:
            query('ALTER FOREIGN TABLE business.lake_renamed RENAME TO lake')
            query('DROP SCHEMA catalog_move')
        assert query('SELECT key,title FROM business.lake') == [['7', 'renamed']]
    elif case == 'invalid_source_options':
        oversized_source = 'x' * 257
        for options in ("source ''", f"source '{oversized_source}'",
                        "source 'lake', unknown_option 'x'",
                        "source 'lake', mapping_id '" + 'x' * 96 + "'"):
            sql = f'CREATE FOREIGN TABLE business.invalid_mapping (key integer) SERVER lemo OPTIONS ({options})'
            rows, errors, _, _ = client.query(sql)
            assert not rows and [error['C'] for error in errors] == ['0A000'], (sql, rows, errors)
            assert query("SELECT to_regclass('business.invalid_mapping') IS NULL") == [['t']], sql
        for source in ('', oversized_source):
            sql = f"ALTER FOREIGN TABLE business.lake OPTIONS (SET source '{source}')"
            rows, errors, _, _ = client.query(sql)
            assert not rows and [error['C'] for error in errors] == ['0A000'], (sql, rows, errors)
            assert query('SELECT key,title FROM business.lake') == [['7', 'renamed']]
        query('ALTER FOREIGN TABLE business.lake OPTIONS (DROP source)')
        try:
            rows, errors, _, _ = client.query('SELECT key,title FROM business.lake')
            assert not rows and [error['C'] for error in errors] == ['0A000'], (rows, errors)
            assert 'requires source option' in errors[0]['M'], errors
        finally:
            query("ALTER FOREIGN TABLE business.lake OPTIONS (ADD source 'lake')")
        assert query('SELECT key,title FROM business.lake') == [['7', 'renamed']]
    elif case == 'invalid_text_datum':
        _,errors,_,_=client.query('SELECT title FROM business.lake');assert errors and errors[0]['C']=='22021',errors;empty_registry()
        assert query('SELECT SUM(amount) AS total FROM business.lake')==[['8']]
    elif case == 'row_exceeds_batch_bytes':
        query('SET lemo.query_result_batch_bytes=256');_,errors,_,_=client.query('SELECT title FROM business.lake')
        assert errors and errors[0]['C']=='XX000',errors;empty_registry()
        query('SET lemo.query_result_batch_bytes=2048');assert query('SELECT title FROM business.lake')==[['x'*600]]
    else:
        raise ValueError(f'Unknown Catalog extra case: {case}')
