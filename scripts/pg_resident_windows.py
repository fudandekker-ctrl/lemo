"""Resident PG windows scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import hashlib
import json
from math import isclose
import struct
ROOT = Path(__file__).resolve().parents[1]

def check_basic_window_ranking(query, client):
    source = "(VALUES (1,10),(2,10),(3,10),(4,20)) AS v(id,k)"
    for expression, expected, oid in (
        ("ROW_NUMBER() OVER (ORDER BY id)", [1, 2, 3, 4], 20),
        ("ROW_NUMBER() OVER (PARTITION BY k ORDER BY id)", [1, 2, 3, 1], 20),
        ("RANK() OVER (ORDER BY k)", [1, 1, 1, 4], 20),
        ("DENSE_RANK() OVER (ORDER BY k)", [1, 1, 1, 2], 20),
        ("PERCENT_RANK() OVER (ORDER BY k)", [0, 0, 0, 1], 701),
        ("PERCENT_RANK() OVER (PARTITION BY k ORDER BY id)", [0, Decimal("0.5"), 1, 0], 701),
        ("CUME_DIST() OVER (ORDER BY k)", [Decimal("0.75"), Decimal("0.75"), Decimal("0.75"), 1], 701),
        ("CUME_DIST() OVER (PARTITION BY k ORDER BY k)", [1, 1, 1, 1], 701),
        ("RANK() OVER ()", [1, 1, 1, 1], 20),
        ("DENSE_RANK() OVER ()", [1, 1, 1, 1], 20),
        ("PERCENT_RANK() OVER ()", [0, 0, 0, 0], 701),
        ("CUME_DIST() OVER ()", [1, 1, 1, 1], 701),
        ("RANK() OVER (PARTITION BY k)", [1, 1, 1, 1], 20),
        ("DENSE_RANK() OVER (PARTITION BY k)", [1, 1, 1, 1], 20),
        ("PERCENT_RANK() OVER (PARTITION BY k)", [0, 0, 0, 0], 701),
        ("CUME_DIST() OVER (PARTITION BY k)", [1, 1, 1, 1], 701),
        ("NTILE(1) OVER (ORDER BY id)", [1, 1, 1, 1], 23),
        ("NTILE(2) OVER (ORDER BY id)", [1, 1, 2, 2], 23),
        ("NTILE(2) OVER (ORDER BY id DESC)", [2, 2, 1, 1], 23),
        ("NTILE(4) OVER (ORDER BY id)", [1, 2, 3, 4], 23),
        ("NTILE(3) OVER (PARTITION BY k ORDER BY id)", [1, 2, 3, 1], 23),
        ("NTILE(3) OVER (ORDER BY id)", [1, 1, 2, 3], 23),
        ("NTILE(8) OVER (ORDER BY id)", [1, 2, 3, 4], 23),
        ("NTILE(2) OVER (PARTITION BY k ORDER BY id)", [1, 1, 2, 1], 23),
    ):
        sql = f"SELECT {expression} AS result FROM {source} ORDER BY id"
        tags = []
        actual, errors, description, _ = client.query(sql, command_tags=tags)
        assert not errors and len(actual) == 4, (sql, actual, errors)
        assert all(len(row) == 1 and row[0] is not None for row in actual), (sql, actual)
        assert tags == ["SELECT 4"], (sql, tags)
        assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
        end = description.index(b"\0", 2)
        assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
        assert [Decimal(row[0]) for row in actual] == expected, (sql, actual, expected)
    for expression, expected, oid in (
        ("ROW_NUMBER()", 1, 20), ("RANK()", 1, 20), ("DENSE_RANK()", 1, 20),
        ("PERCENT_RANK()", 0, 701), ("CUME_DIST()", 1, 701), ("NTILE(2)", 1, 23),
    ):
        for predicate, wanted in (("", [[Decimal(expected)]]), (" WHERE FALSE", [])):
            sql = f"SELECT {expression} OVER () AS result{predicate}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and len(rows) == len(wanted), (sql, rows, errors)
            assert [[Decimal(value)] for (value,) in rows] == wanted, (sql, rows, wanted)
            assert tags == [f"SELECT {len(wanted)}"], (sql, tags)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert description[2:end] == b"result", (sql, description)
            assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)

    for expression in ("NTILE(NULL::INTEGER)", "NTH_VALUE(id::INTEGER,NULL::INTEGER)"):
        sql = f"SELECT {expression} OVER (ORDER BY id) AS result FROM {source} ORDER BY id"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert not errors and rows == [[None]] * 4, (sql, rows, errors)
        assert tags == ["SELECT 4"], (sql, tags)
        assert description and struct.unpack_from("!H", description)[0] == 1, (sql, description)
        end = description.index(b"\0", 2)
        assert description[2:end] == b"result", (sql, description)
        assert struct.unpack_from("!I", description, end + 7)[0] == 23, (sql, description)


    nullable_source = "(VALUES (1,NULL::INTEGER),(2,10),(3,NULL),(4,20),(5,20)) AS v(id,k)"
    for expression, window, expected in (
        ("RANK()", "ORDER BY k NULLS FIRST", [1, 3, 1, 4, 4]),
        ("DENSE_RANK()", "ORDER BY k NULLS FIRST", [1, 2, 1, 3, 3]),
        ("PERCENT_RANK()", "ORDER BY k NULLS FIRST", [0, Decimal("0.5"), 0, Decimal("0.75"), Decimal("0.75")]),
        ("CUME_DIST()", "ORDER BY k NULLS FIRST", [Decimal("0.4"), Decimal("0.6"), Decimal("0.4"), 1, 1]),
        ("ROW_NUMBER()", "PARTITION BY k ORDER BY id", [1, 1, 2, 1, 2]),
        ("RANK()", "PARTITION BY k ORDER BY id", [1, 1, 2, 1, 2]),
        ("COUNT(*)", "PARTITION BY k", [2, 1, 2, 2, 2]),
    ):
        sql = f"SELECT {expression} OVER ({window}) FROM {nullable_source} ORDER BY id"
        actual = query(sql)
        assert len(actual) == len(expected) and all(len(row) == 1 and row[0] is not None for row in actual), (
            sql, actual,
        )
        assert [Decimal(value) for (value,) in actual] == expected, (sql, actual, expected)


def check_basic_window_values(query, failed, client):
    frame = "ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    moving = "ORDER BY user_id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"
    next_row = "ORDER BY user_id ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING"
    excluded_current = (
        "ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
    )

    for expression, expected in (
        ("LAG(7)", None), ("LAG(7,0)", "7"), ("LAG(7,1,99)", "99"),
        ("LEAD(7)", None), ("LEAD(7,0)", "7"), ("LEAD(7,1,99)", "99"),
        ("FIRST_VALUE(7)", "7"), ("LAST_VALUE(7)", "7"),
        ("NTH_VALUE(7,1)", "7"), ("NTH_VALUE(7,2)", None),
        ("FIRST_VALUE(NULL::INTEGER)", None), ("LAST_VALUE(NULL::INTEGER)", None),
        ("NTH_VALUE(NULL::INTEGER,1)", None),
    ):
        for predicate, wanted in (("", [[expected]]), (" WHERE FALSE", [])):
            sql = f"SELECT {expression} OVER () AS result{predicate}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == wanted, (sql, rows, errors)
            assert tags == [f"SELECT {len(wanted)}"], (sql, tags)
            assert description and struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert description[2:end] == b"result", (sql, description)
            assert struct.unpack_from("!I", description, end + 7)[0] == 23, (sql, description)

    cases = [
        ("LAG(user_id) OVER (ORDER BY user_id)", [None, "0", "1"]),
        ("LAG(user_id,2) OVER (ORDER BY user_id)", [None, None, "0"]),
        ("LAG(user_id,2,99) OVER (ORDER BY user_id)", ["99", "99", "0"]),
        ("LEAD(user_id) OVER (ORDER BY user_id)", ["1", "2", None]),
        ("LEAD(user_id,2) OVER (ORDER BY user_id)", ["2", None, None]),
        ("LEAD(user_id,2,99) OVER (ORDER BY user_id)", ["2", "99", "99"]),
        *(
            (f"{function}(user_id,{offset},{default}) OVER (ORDER BY user_id)", [expected] * 3)
            for function in ("LAG", "LEAD")
            for offset in (3, -3)
            for default, expected in (("99", "99"), ("NULL::BIGINT", None))
        ),
        ("LAG(amount,0,99) OVER (ORDER BY user_id)", [None, "1", "2"]),
        ("LEAD(amount,0,99) OVER (ORDER BY user_id)", [None, "1", "2"]),
        ("LAG(amount,-1,99) OVER (ORDER BY user_id)", ["1", "2", "99"]),
        ("LEAD(amount,-1,99) OVER (ORDER BY user_id)", ["99", None, "1"]),
        ("LAG(amount,NULL::INTEGER,99) OVER (ORDER BY user_id)", [None, None, None]),
        ("LEAD(amount,NULL::INTEGER,99) OVER (ORDER BY user_id)", [None, None, None]),
        ("LAG(amount,1,99) OVER (ORDER BY user_id)", ["99", None, "1"]),
        (
            "LAG(amount,1,99) OVER (ORDER BY user_id ROWS BETWEEN CURRENT ROW AND CURRENT ROW)",
            ["99", None, "1"],
        ),
        (
            "LEAD(amount,1,99) OVER (ORDER BY user_id ROWS BETWEEN CURRENT ROW AND CURRENT ROW)",
            ["1", "2", "99"],
        ),
        ("LEAD(amount,1,99) OVER (ORDER BY user_id DESC)", ["99", None, "1"]),
        (f"FIRST_VALUE(user_id) OVER ({frame})", ["0", "0", "0"]),
        (f"LAST_VALUE(user_id) OVER ({frame})", ["2", "2", "2"]),
        (f"NTH_VALUE(user_id,2) OVER ({frame})", ["1", "1", "1"]),
        (f"NTH_VALUE(user_id,4) OVER ({frame})", [None, None, None]),
        *(
            (f"NTH_VALUE(amount,{position}) OVER ({frame})", [expected] * 3)
            for position, expected in ((1, None), (2, "1"), (3, "2"), (4, None))
        ),
        (
            "NTH_VALUE(amount,3) OVER (ORDER BY user_id ROWS UNBOUNDED PRECEDING)",
            [None, None, "2"],
        ),
        (f"NTH_VALUE(user_id,NULL::INTEGER) OVER ({frame})", [None, None, None]),
        (f"FIRST_VALUE(amount) OVER ({frame})", [None, None, None]),
        *(
            (f"{function} OVER (ORDER BY amount NULLS {nulls} "
             "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)", [expected] * 3)
            for nulls, values in (("FIRST", (None, "2", "1")), ("LAST", ("1", None, "2")))
            for function, expected in zip(("FIRST_VALUE(amount)", "LAST_VALUE(amount)", "NTH_VALUE(amount,2)"), values)
        ),
        ("LAST_VALUE(amount) OVER (ORDER BY user_id)", [None, "1", "2"]),
        (f"FIRST_VALUE(amount) OVER ({moving})", [None, None, "1"]),
        (f"LAST_VALUE(amount) OVER ({moving})", ["1", "2", "2"]),
        (f"NTH_VALUE(amount,2) OVER ({moving})", ["1", "1", "2"]),
        (f"FIRST_VALUE(amount) OVER ({next_row})", ["1", "2", None]),
        (f"LAST_VALUE(amount) OVER ({next_row})", ["1", "2", None]),
        (f"NTH_VALUE(amount,1) OVER ({next_row})", ["1", "2", None]),
        (f"FIRST_VALUE(user_id) OVER ({excluded_current})", [None, "0", "0"]),
        (f"LAST_VALUE(amount) OVER ({excluded_current})", [None, None, "1"]),
        (f"NTH_VALUE(user_id,2) OVER ({excluded_current})", [None, None, "1"]),
    ]
    for expression, expected in cases:
        sql = f"SELECT {expression} AS result FROM orders WHERE user_id<3 ORDER BY user_id"
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)

    source = "(VALUES (1,1,10),(2,2,20),(3,1,NULL::INTEGER),(4,2,40),(5,3,50)) AS v(id,k,x)"
    for function, expected in (
        ("LAG", ["99", "99", "10", "20", "99"]),
        ("LEAD", [None, "40", "99", "99", "99"]),
    ):
        sql = f"SELECT {function}(x,1,99) OVER (PARTITION BY k ORDER BY id) FROM {source} ORDER BY id"
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)

    partition_frame = "PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    for expression, expected in (
        ("FIRST_VALUE(x)", ["10", "20", "10", "20", "50"]),
        ("LAST_VALUE(x)", [None, "40", None, "40", "50"]),
        ("NTH_VALUE(x,2)", [None, "40", None, "40", None]),
    ):
        sql = f"SELECT {expression} OVER ({partition_frame}) FROM {source} ORDER BY id"
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)

    for window in (
        "w AS (ORDER BY user_id)",
        "base AS (ORDER BY user_id), w AS (base ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    ):
        sql = ("SELECT ROW_NUMBER() OVER w AS n FROM orders WHERE user_id<3 "
               f"WINDOW {window} ORDER BY user_id")
        actual = query(sql)
        assert actual == [["1"], ["2"], ["3"]], (sql, actual)

    for expression, window, expected in (
        (
            "ROW_NUMBER() OVER w",
            "base AS (PARTITION BY k), w AS (base ORDER BY id)",
            [["1"], ["2"], ["1"]],
        ),
        (
            "ROW_NUMBER() OVER (base ORDER BY id)",
            "base AS (PARTITION BY k)",
            [["1"], ["2"], ["1"]],
        ),
        (
            "COUNT(*) OVER w",
            "w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            [["1"], ["2"], ["2"]],
        ),
    ):
        sql = (f"SELECT {expression} FROM (VALUES (1,10),(2,10),(3,20)) AS v(id,k) "
               f"WINDOW {window} ORDER BY id")
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    source = "FROM (VALUES (1,10),(2,10),(3,20)) AS v(id,k)"
    framed = "w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
    for expression, definition, state in (
        ("COUNT(*) OVER (w)", framed, "42P20"),
        ("COUNT(*) OVER copied", framed + ", copied AS (w)", "42P20"),
        ("COUNT(*) OVER (w ORDER BY k)", "w AS (ORDER BY id)", "42P20"),
        ("COUNT(*) OVER (w PARTITION BY k)", "w AS (ORDER BY id)", "42P20"),
        ("COUNT(*) OVER missing", "w AS (ORDER BY id)", "42704"),
    ):
        failed(f"SELECT {expression} {source} WINDOW {definition}", state)
    sql = f"SELECT COUNT(*) OVER w {source} WINDOW {framed} ORDER BY id"
    assert query(sql) == [["1"], ["2"], ["2"]], sql


def check_basic_window_aggregates(query, client):
    local_sql = "SELECT SUM(7) OVER () AS result"
    rows, errors, description, _ = client.query(local_sql)
    assert not errors and rows == [["7"]] and description, (local_sql, rows, errors)
    field = description.index(b"\0", 2)
    assert struct.unpack_from("!I", description, field + 7)[0] == 20, (local_sql, description)

    # VALUES admits an otherwise source-free query to the native business path.
    source = " FROM (VALUES (1)) AS input(dummy)"
    native_plan = json.loads(query("EXPLAIN (FORMAT JSON) " + local_sql + source)[0][0])[0]
    assert native_plan["Planning Path"] == "native" and native_plan["Fallback"].startswith("disabled"), native_plan
    for aggregate, expected, oid in (
        ("COUNT(*)", "1", 20), ("COUNT(NULL::INTEGER)", "0", 20),
        ("SUM(7)", "7", 1700), ("AVG(7)", "7", 701), ("MIN(7)", "7", 23), ("MAX(7)", "7", 23),
        ("BOOL_AND(TRUE)", "t", 16), ("BOOL_OR(FALSE)", "f", 16), ("EVERY(TRUE)", "t", 16),
        ("STDDEV_SAMP(2::DOUBLE PRECISION)", None, 701), ("STDDEV_POP(2::DOUBLE PRECISION)", "0", 701),
        ("VAR_SAMP(2::DOUBLE PRECISION)", None, 701), ("VAR_POP(2::DOUBLE PRECISION)", "0", 701),
        ("STDDEV(2::DOUBLE PRECISION)", None, 701), ("VARIANCE(2::DOUBLE PRECISION)", None, 701),
        ("COVAR_SAMP(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", None, 701),
        ("COVAR_POP(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "0", 701),
        ("CORR(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "NaN", 701),
        ("REGR_AVGX(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "5", 701),
        ("REGR_AVGY(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "2", 701),
        ("REGR_COUNT(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "1", 20),
        ("COUNT(*) FILTER (WHERE TRUE)", "1", 20), ("COUNT(*) FILTER (WHERE FALSE)", "0", 20),
        ("COUNT(*) FILTER (WHERE NULL::BOOLEAN)", "0", 20),
    ):
        for predicate, wanted in (("", [[expected]]), (" WHERE FALSE", [])):
            sql = f"SELECT {aggregate} OVER () AS result{source}{predicate}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == wanted, (sql, rows, errors)
            assert tags == [f"SELECT {len(wanted)}"], (sql, tags)
            assert description and struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert description[2:end] == b"result", (sql, description)
            actual_oid = struct.unpack_from("!I", description, end + 7)[0]
            if actual_oid != oid:
                plan, plan_errors, _, _ = client.query("EXPLAIN (FORMAT JSON) " + sql)
                raise AssertionError((sql, actual_oid, oid, plan, plan_errors))

    cases = [
        ("COUNT(*)", 3),
        ("COUNT(amount)", 2),
        ("COUNT(*) FILTER (WHERE amount>1)", 1),
        ("SUM(amount)", 3),
        ("AVG(amount)", Decimal("1.5")),
        ("MIN(amount)", 1),
        ("MAX(amount)", 2),
        ("BOOL_AND(amount>1)", "f"),
        ("BOOL_OR(amount>1)", "t"),
        ("EVERY(amount>1)", "f"),
        ("STDDEV_SAMP(amount)", 0.5 ** 0.5),
        ("STDDEV(amount)", 0.5 ** 0.5),
        ("STDDEV_POP(amount)", 0.5),
        ("VAR_SAMP(amount)", Decimal("0.5")),
        ("VARIANCE(amount)", Decimal("0.5")),
        ("VAR_POP(amount)", Decimal("0.25")),
        ("COVAR_SAMP(amount,user_id)", Decimal("0.5")),
        ("COVAR_POP(amount,user_id)", Decimal("0.25")),
        ("CORR(amount,user_id)", 1.0),
        ("REGR_AVGX(amount,user_id)", Decimal("1.5")),
        ("REGR_AVGY(amount,user_id)", Decimal("1.5")),
        ("REGR_COUNT(amount,user_id)", 2),
    ]
    for expression, expected in cases:
        sql = f"SELECT {expression} OVER () AS result FROM orders WHERE user_id<3 ORDER BY user_id"
        actual = query(sql)
        assert len(actual) == 3 and all(len(row) == 1 and row[0] is not None for row in actual), (sql, actual)
        values = [row[0] if isinstance(expected, str) else Decimal(row[0]) for row in actual]
        if isinstance(expected, float):
            assert all(isclose(float(value), expected, rel_tol=1e-12) for value in values), (sql, actual, expected)
        else:
            assert values == [expected] * 3, (sql, actual, expected)
        frame = "ORDER BY user_id ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW"
        empty_sql = f"SELECT {expression} OVER ({frame}) AS result FROM orders WHERE user_id<3 ORDER BY user_id"
        empty_result = query(empty_sql)
        empty_value = "0" if expression.startswith(("COUNT(", "REGR_COUNT(")) else None
        assert empty_result == [[empty_value]] * 3, (empty_sql, empty_result, empty_value)

    prefix = "ORDER BY user_id ROWS UNBOUNDED PRECEDING"
    for expression, expected in (
        ("COUNT(*)", [0, 0, 1]),
        ("COUNT(amount)", [0, 0, 1]),
        ("SUM(amount)", [None, None, 2]),
        ("AVG(amount)", [None, None, 2]),
        ("MIN(amount)", [None, None, 2]),
        ("MAX(amount)", [None, None, 2]),
        ("BOOL_AND(amount>2)", [None, None, "f"]),
        ("BOOL_OR(amount>1)", [None, None, "t"]),
        ("EVERY(amount>2)", [None, None, "f"]),
    ):
        sql = (f"SELECT {expression} FILTER (WHERE amount>1) OVER ({prefix}) "
               "FROM orders WHERE user_id<3 ORDER BY user_id")
        actual = query(sql)
        assert len(actual) == len(expected) and all(len(row) == 1 for row in actual), (sql, actual)
        values = [Decimal(row[0]) if row[0] is not None and isinstance(expected[-1], int)
                  else row[0] for row in actual]
        assert values == expected, (sql, actual, expected)


    source = "(VALUES (1,NULL::DOUBLE PRECISION),(2,1),(3,3),(4,NULL)) AS v(id,x)"
    frame = "ORDER BY id ROWS UNBOUNDED PRECEDING"
    for expression, expected in (
        ("VAR_POP(x)", [None, 0, 1, 1]),
        ("VAR_SAMP(x)", [None, None, 2, 2]),
        ("STDDEV_POP(x)", [None, 0, 1, 1]),
        ("STDDEV_SAMP(x)", [None, None, 2 ** 0.5, 2 ** 0.5]),
    ):
        sql = f"SELECT {expression} OVER ({frame}) FROM {source} ORDER BY id"
        actual = query(sql)
        assert len(actual) == len(expected) and all(len(row) == 1 for row in actual), (sql, actual)
        for (value,), wanted in zip(actual, expected):
            if wanted is None:
                assert value is None, (sql, actual, expected)
            else:
                assert value is not None and isclose(float(value), wanted, rel_tol=1e-12), (sql, actual, expected)


    paired_source = ("(VALUES (1,NULL::DOUBLE PRECISION,9::DOUBLE PRECISION),"
                     "(2,1,2),(3,8,NULL),(4,3,6)) AS v(id,x,y)")
    for expression, expected in (
        ("COVAR_POP(y,x)", [None, 0, 0, 2]),
        ("COVAR_SAMP(y,x)", [None, None, None, 4]),
        ("REGR_COUNT(y,x)", [0, 1, 1, 2]),
        ("REGR_AVGX(y,x)", [None, 1, 1, 2]),
        ("REGR_AVGY(y,x)", [None, 2, 2, 4]),
    ):
        sql = f"SELECT {expression} OVER ({frame}) FROM {paired_source} ORDER BY id"
        actual = query(sql)
        assert len(actual) == len(expected) and all(len(row) == 1 for row in actual), (sql, actual)
        values = [None if value is None else Decimal(value) for (value,) in actual]
        assert values == expected, (sql, actual, expected)


def check_basic_window_frames(query, failed):
    source = "(VALUES (1,10),(2,10),(3,12),(4,15)) AS v(id,k)"
    for invalid_frame in (
        "GROUPS CURRENT ROW",
        "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
        "ORDER BY k,id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
        "ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING",
    ):
        failed(f"SELECT COUNT(*) OVER ({invalid_frame}) FROM {source}", "42P20")

    for frame, expected in (
        ("ORDER BY k,id RANGE CURRENT ROW", [["1"], ["1"], ["1"], ["1"]]),
        ("ORDER BY k,id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW", [["1"], ["2"], ["2"], ["2"]]),
    ):
        sql = f"SELECT COUNT(*) OVER ({frame}) FROM {source} ORDER BY id"
        assert query(sql) == expected, (sql, expected)

    whole = "ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    cases = [
        ("", [4, 4, 4, 4]),
        *(
            (f"{prefix} BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", [4, 4, 4, 4])
            for prefix in ("ROWS", "RANGE", "ORDER BY k ROWS", "ORDER BY k RANGE", "ORDER BY k GROUPS")
        ),
        ("ORDER BY k", [2, 2, 3, 4]),
        ("ORDER BY k DESC", [4, 4, 2, 1]),
        ("ORDER BY k RANGE UNBOUNDED PRECEDING", [2, 2, 3, 4]),
        ("ORDER BY id ROWS UNBOUNDED PRECEDING", [1, 2, 3, 4]),
        ("ORDER BY k ROWS CURRENT ROW", [1, 1, 1, 1]),
        ("ORDER BY k RANGE CURRENT ROW", [2, 2, 1, 1]),
        ("RANGE CURRENT ROW", [4, 4, 4, 4]),
        ("RANGE CURRENT ROW EXCLUDE NO OTHERS", [4, 4, 4, 4]),
        ("RANGE CURRENT ROW EXCLUDE CURRENT ROW", [3, 3, 3, 3]),
        ("RANGE CURRENT ROW EXCLUDE GROUP", [0, 0, 0, 0]),
        ("RANGE CURRENT ROW EXCLUDE TIES", [1, 1, 1, 1]),
        ("ORDER BY k GROUPS CURRENT ROW", [2, 2, 1, 1]),
        ("ORDER BY id ROWS 1 PRECEDING", [1, 2, 2, 2]),
        ("ORDER BY k RANGE 2 PRECEDING", [2, 2, 3, 1]),
        ("ORDER BY k GROUPS 1 PRECEDING", [2, 2, 3, 2]),
        ("ORDER BY k GROUPS UNBOUNDED PRECEDING", [2, 2, 3, 4]),
        ("ORDER BY k ROWS BETWEEN 0 PRECEDING AND 0 FOLLOWING", [1, 1, 1, 1]),
        ("ORDER BY k ROWS BETWEEN 0 PRECEDING AND CURRENT ROW", [1, 1, 1, 1]),
        ("ORDER BY k ROWS BETWEEN CURRENT ROW AND 0 FOLLOWING", [1, 1, 1, 1]),
        ("ORDER BY k RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING", [2, 2, 1, 1]),
        ("ORDER BY k RANGE BETWEEN 0 PRECEDING AND CURRENT ROW", [2, 2, 1, 1]),
        ("ORDER BY k RANGE BETWEEN CURRENT ROW AND 0 FOLLOWING", [2, 2, 1, 1]),
        ("ORDER BY k GROUPS BETWEEN 0 PRECEDING AND 0 FOLLOWING", [2, 2, 1, 1]),
        ("ORDER BY k GROUPS BETWEEN 0 PRECEDING AND CURRENT ROW", [2, 2, 1, 1]),
        ("ORDER BY k GROUPS BETWEEN CURRENT ROW AND 0 FOLLOWING", [2, 2, 1, 1]),
        ("ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW", [1, 2, 2, 2]),
        ("ORDER BY k RANGE BETWEEN 2 PRECEDING AND CURRENT ROW", [2, 2, 3, 1]),
        ("ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW", [2, 2, 3, 2]),
        ("ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING", [2, 2, 2, 1]),
        ("ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING", [1, 1, 1, 0]),
        ("ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", [4, 3, 2, 1]),
        ("ORDER BY k RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING", [3, 3, 1, 1]),
        ("ORDER BY k DESC RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING", [2, 2, 3, 1]),
        ("ORDER BY k RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", [4, 4, 2, 1]),
        ("ORDER BY k GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING", [3, 3, 2, 1]),
        ("ORDER BY k GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING", [1, 1, 1, 0]),
        ("ORDER BY k GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", [4, 4, 2, 1]),
        ("ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING", [0, 1, 1, 1]),
        ("ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 PRECEDING", [0, 0, 2, 0]),
        ("ORDER BY k RANGE BETWEEN 2 FOLLOWING AND 2 FOLLOWING", [1, 1, 0, 0]),
        *(
            (f"{prefix} BETWEEN {bounds}", [0, 0, 0, 0])
            for prefix in ("ORDER BY id ROWS", "ORDER BY k RANGE", "ORDER BY k GROUPS")
            for bounds in ("1 PRECEDING AND 2 PRECEDING", "2 FOLLOWING AND 1 FOLLOWING")
        ),
        ("ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 PRECEDING", [0, 0, 2, 1]),
        *(
            (f"ORDER BY k {mode} BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE {exclusion}", expected)
            for mode in ("RANGE", "GROUPS")
            for exclusion, expected in (
                ("NO OTHERS", [2, 2, 3, 4]),
                ("CURRENT ROW", [1, 1, 2, 3]),
                ("GROUP", [0, 0, 2, 3]),
                ("TIES", [1, 1, 3, 4]),
            )
        ),
        (f"{whole} EXCLUDE NO OTHERS", [4, 4, 4, 4]),
        (f"{whole} EXCLUDE CURRENT ROW", [3, 3, 3, 3]),
        (f"{whole} EXCLUDE GROUP", [2, 2, 3, 3]),
        (f"{whole} EXCLUDE TIES", [3, 3, 4, 4]),
    ]
    for frame, expected in cases:
        sql = f"SELECT COUNT(*) OVER ({frame}) AS n FROM {source} ORDER BY id"
        actual = query(sql)
        assert actual == [[str(value)] for value in expected], (sql, actual, expected)

    for exclusion, expected in (
        ("NO OTHERS", [["47"], ["47"], ["47"], ["47"]]),
        ("CURRENT ROW", [["37"], ["37"], ["35"], ["32"]]),
        ("GROUP", [[None], [None], [None], [None]]),
        ("TIES", [["10"], ["10"], ["12"], ["15"]]),
    ):
        frame = f"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE {exclusion}"
        sql = f"SELECT SUM(k) OVER ({frame}) FROM {source} ORDER BY id"
        assert query(sql) == expected, (sql, expected)

    for exclusion, expected in (
        ("NO OTHERS", [["1", "10"], ["1", "10"], ["1", "12"], ["1", "15"]]),
        ("CURRENT ROW", [["0", None]] * 4),
        ("GROUP", [["0", None]] * 4),
        ("TIES", [["1", "10"], ["1", "10"], ["1", "12"], ["1", "15"]]),
    ):
        frame = f"ORDER BY k ROWS CURRENT ROW EXCLUDE {exclusion}"
        sql = f"SELECT COUNT(*) OVER ({frame}), SUM(k) OVER ({frame}) FROM {source} ORDER BY id"
        assert query(sql) == expected, (sql, expected)

    for mode in ("RANGE", "GROUPS"):
        for exclusion, expected in (
            ("NO OTHERS", [["2", "20"], ["2", "20"], ["1", "12"], ["1", "15"]]),
            ("CURRENT ROW", [["1", "10"], ["1", "10"], ["0", None], ["0", None]]),
            ("GROUP", [["0", None]] * 4),
            ("TIES", [["1", "10"], ["1", "10"], ["1", "12"], ["1", "15"]]),
        ):
            frame = f"ORDER BY k {mode} CURRENT ROW EXCLUDE {exclusion}"
            sql = f"SELECT COUNT(*) OVER ({frame}), SUM(k) OVER ({frame}) FROM {source} ORDER BY id"
            assert query(sql) == expected, (sql, expected)

    for kind, first, second, third, distance in (
        ("BIGINT", "10", "12", "15", "2"),
        ("REAL", "1", "1.5", "2.25", "0.5"),
        ("NUMERIC(12,2)", "1", "1.5", "2.25", "0.5"),
    ):
        offset_type = "NUMERIC" if kind.startswith("NUMERIC") else kind
        values = ", ".join(
            f"({index},{value}::{kind})"
            for index, value in enumerate(("NULL", "NULL", first, second, third), 1)
        )
        sql = (f"SELECT COUNT(*) OVER (ORDER BY k NULLS FIRST RANGE BETWEEN "
               f"{distance}::{offset_type} PRECEDING AND CURRENT ROW) "
               f"FROM (VALUES {values}) AS v(id,k) ORDER BY id")
        assert query(sql) == [["2"], ["2"], ["1"], ["2"], ["1"]], sql


def check_basic_window_result_types(client, query):
    types = [
        ("SMALLINT", 21, "1", "2"), ("INTEGER", 23, "1", "2"),
        ("BIGINT", 20, "1", "2"), ("NUMERIC(12,2)", 1700, "1.25", "2.50"),
        ("REAL", 700, "1.25", "2.50"), ("DOUBLE PRECISION", 701, "1.25", "2.50"),
        ("BOOLEAN", 16, "true", "false"), ("TEXT", 25, "你好", "second"),
        ("DATE", 1082, "2024-02-29", "2024-03-01"),
        ("TIME", 1083, "01:00:00", "02:00:00"),
        ("TIMESTAMP", 1114, "2024-02-29 01:00:00", "2024-02-29 02:00:00"),
        ("TIMESTAMPTZ", 1184, "2024-02-29 01:00:00+00", "2024-02-29 02:00:00+00"),
        ("UUID", 2950, "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"),
        ("BYTEA", 17, r"\x00", r"\xff"),
    ]
    frame = "ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    for kind, oid, first_literal, last_literal in types:
        source = (f"(VALUES (1,CAST('{first_literal}' AS {kind})),(2,CAST(NULL AS {kind})),"
                  f"(3,CAST('{last_literal}' AS {kind}))) AS input_rows(id,v)")
        baseline = query(f"SELECT v FROM {source} ORDER BY id")
        assert len(baseline) == 3 and baseline[1] == [None], (kind, baseline)
        first, last = baseline[0][0], baseline[2][0]
        assert first is not None and last is not None and first != last, (kind, baseline)
        sql = (
            "SELECT LAG(v) OVER (ORDER BY id) AS lag_one, LEAD(v) OVER (ORDER BY id) AS lead_one,"
            " LAG(v,2) OVER (ORDER BY id) AS lag_two, LEAD(v,2) OVER (ORDER BY id) AS lead_two,"
            f" LAG(v,2,CAST('{last_literal}' AS {kind})) OVER (ORDER BY id) AS lag_default,"
            f" LEAD(v,2,CAST('{first_literal}' AS {kind})) OVER (ORDER BY id) AS lead_default,"
            f" FIRST_VALUE(v) OVER ({frame}), LAST_VALUE(v) OVER ({frame}),"
            f" NTH_VALUE(v,2) OVER ({frame}) FROM {source}"
        )
        expected = [[None, None, None, last, last, last, first, last, None],
                    [first, last, None, None, last, first, first, last, None],
                    [None, None, first, None, first, first, first, last, None]]
        for predicate, wanted in (("", expected), (" WHERE FALSE", [])):
            statement = f"{sql}{predicate} ORDER BY id"
            tags = []
            actual, errors, description, _ = client.query(statement, command_tags=tags)
            assert not errors and actual == wanted, (kind, statement, actual, errors, wanted)
            assert tags == [f"SELECT {len(wanted)}"], (kind, statement, tags)
            offset = 2
            result_oids = []
            for _ in range(struct.unpack_from("!H", description)[0]):
                end = description.index(b"\0", offset)
                result_oids.append(struct.unpack_from("!I", description, end + 7)[0])
                if kind == "NUMERIC(12,2)":
                    typmod = struct.unpack_from("!i", description, end + 13)[0]
                    assert typmod == (12 << 16) + 6, (kind, statement, typmod)
                offset = end + 19
            assert result_oids == [oid] * 9, (kind, statement, result_oids)


def check_basic_bound_window_frames(query, client):
    cases = [
        (
            "bigint", ("0", "1", "3"),
            "SELECT COUNT(*) OVER (ORDER BY user_id ROWS BETWEEN $1 PRECEDING AND CURRENT ROW) "
            "FROM orders WHERE user_id<3 ORDER BY user_id",
            [["1"], ["1"], ["1"]], [["1"], ["2"], ["2"]], [["1"], ["2"], ["3"]],
            None,
        ),
        (
            "bigint", ("0", "1", "3", "NULL"),
            "SELECT COUNT(*) OVER (ORDER BY k GROUPS BETWEEN $1 PRECEDING AND CURRENT ROW) "
            "FROM (VALUES (1,10),(2,10),(3,20)) AS v(id,k) ORDER BY id",
            [["2"], ["2"], ["1"]], [["2"], ["2"], ["3"]], [["2"], ["2"], ["3"]],
            [["2"], ["2"], ["1"]],
        ),
        (
            "numeric", ("0", "0.5", "2"),
            "SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) "
            "FROM (VALUES (1,1::NUMERIC(12,2)),(2,1.5),(3,2.25)) AS v(id,k) ORDER BY id",
            [["1"], ["1"], ["1"]], [["1"], ["2"], ["1"]], [["1"], ["2"], ["3"]],
            None,
        ),
        (
            "interval", ("'0 hours'", "'1 hour'", "'4 hours'"),
            "SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN $1 PRECEDING AND CURRENT ROW) "
            "FROM (VALUES (TIMESTAMP '2024-02-29 23:00'),(TIMESTAMP '2024-03-01 00:00'),"
            "(TIMESTAMP '2024-03-01 02:00')) AS v(k) ORDER BY k",
            [["1"], ["1"], ["1"]], [["1"], ["2"], ["1"]], [["1"], ["2"], ["3"]],
            None,
        ),
    ]
    for param_type, offsets, sql, zero, positive, full_prefix, null_expected in cases:
        query(f"PREPARE basic_frame({param_type}) AS {sql}")
        try:
            expected_rows = (zero, positive, full_prefix)
            if null_expected is not None:
                expected_rows += (null_expected,)
            for offset, expected in zip((*offsets, offsets[0]), (*expected_rows, zero), strict=True):
                actual = query(f"EXECUTE basic_frame({offset})")
                assert actual == expected, (sql, offset, actual, expected)
            if null_expected is not None:
                negative_sql = "EXECUTE basic_frame(-1)"
                tags = []
                rows, errors, _, _ = client.query(negative_sql, command_tags=tags)
                assert len(errors) == 1 and errors[0]["C"] == "XX000" and (
                    "Invalid GROUPS PRECEDING value" in errors[0]["M"]
                ), errors
                assert rows == [] and tags == [], (rows, tags)
                assert query("EXECUTE basic_frame(0)") == zero
        finally:
            query("DEALLOCATE basic_frame")

    for mode, sort_key, expected_values in (
        ("ROWS", "id", ((1, 1, 1), (1, 2, 2), (2, 2, 1), (2, 3, 2))),
        ("GROUPS", "k", ((2, 2, 1), (2, 2, 3), (3, 3, 1), (3, 3, 3))),
    ):
        sql = (
            f"SELECT COUNT(*) OVER (ORDER BY {sort_key} {mode} BETWEEN $1 PRECEDING AND $2 FOLLOWING) "
            "FROM (VALUES (1,10),(2,10),(3,20)) AS v(id,k) ORDER BY id"
        )
        query(f"PREPARE paired_frame(bigint,bigint) AS {sql}")
        try:
            for (lower, upper), expected in zip(((0, 0), (1, 0), (0, 1), (1, 1)), expected_values, strict=True):
                execute = f"EXECUTE paired_frame({lower},{upper})"
                assert query(execute) == [[str(value)] for value in expected], (mode, execute, expected)
        finally:
            query("DEALLOCATE paired_frame")

    for param_type, zero, step, values in (
        ("numeric", "0", "0.5", "(1,1::NUMERIC(8,2)),(2,1.5),(3,2.25)"),
        ("interval", "'0 hours'", "'1 hour'",
         "(1,TIMESTAMP '2024-02-29 23:00'),(2,TIMESTAMP '2024-03-01 00:00'),(3,TIMESTAMP '2024-03-01 02:00')"),
    ):
        sql = (
            "SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN $1 PRECEDING AND $2 FOLLOWING) "
            f"FROM (VALUES {values}) AS v(id,k) ORDER BY id"
        )
        query(f"PREPARE paired_range({param_type},{param_type}) AS {sql}")
        try:
            for lower, upper, expected in (
                (zero, zero, [["1"], ["1"], ["1"]]),
                (step, zero, [["1"], ["2"], ["1"]]),
                (zero, step, [["2"], ["1"], ["1"]]),
                (step, step, [["2"], ["2"], ["1"]]),
            ):
                execute = f"EXECUTE paired_range({lower},{upper})"
                assert query(execute) == expected, (param_type, execute, expected)
        finally:
            query("DEALLOCATE paired_range")

    sql = ("SELECT COUNT(*) OVER (ORDER BY day RANGE BETWEEN INTERVAL '1 day' PRECEDING AND CURRENT ROW) "
           "FROM (VALUES (DATE '2024-02-28'),(DATE '2024-02-29'),(DATE '2024-03-02')) AS v(day) ORDER BY day")
    actual = query(sql)
    assert actual == [["1"], ["2"], ["1"]], (sql, actual)

    for kind, keys in (
        ("TIME", ("00:00", "00:00", "01:00", "03:00")),
        ("TIMESTAMP", ("2024-02-29 23:00", "2024-02-29 23:00", "2024-03-01 00:00", "2024-03-01 02:00")),
        ("TIMESTAMPTZ", ("2024-02-29 23:00+00", "2024-03-01 07:00+08",
                         "2024-03-01 00:00+00", "2024-03-01 02:00+00")),
    ):
        values = ", ".join(f"({index},{kind} '{key}')" for index, key in enumerate(keys, 1))
        sql = ("SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW) "
               f"FROM (VALUES {values}) AS v(id,k) ORDER BY id")
        actual = query(sql)
        assert actual == [["2"], ["2"], ["3"], ["1"]], (sql, actual)

        for frame in (
            "ORDER BY k RANGE BETWEEN CURRENT ROW AND INTERVAL '1 hour' FOLLOWING",
            "ORDER BY k DESC RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW",
        ):
            sql = f"SELECT COUNT(*) OVER ({frame}) FROM (VALUES {values}) AS v(id,k) ORDER BY id"
            assert query(sql) == [["3"], ["3"], ["1"], ["1"]], sql

    for kind, keys in (
        ("TIME", ("00:00:00", "00:00:00.000001", "00:00:00.000003")),
        ("TIMESTAMP", ("2024-02-29 23:59:59.999999", "2024-03-01 00:00:00", "2024-03-01 00:00:00.000002")),
        ("TIMESTAMPTZ", ("2024-02-29 23:59:59.999999+00", "2024-03-01 08:00:00+08",
                         "2024-03-01 00:00:00.000002+00")),
    ):
        values = ", ".join(f"({index},{kind} '{key}')" for index, key in enumerate(keys, 1))
        for bounds, expected in (
            ("INTERVAL '1 microsecond' PRECEDING AND CURRENT ROW", [["1"], ["2"], ["1"]]),
            ("CURRENT ROW AND INTERVAL '1 microsecond' FOLLOWING", [["2"], ["1"], ["1"]]),
        ):
            sql = (
                f"SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN {bounds}) "
                f"FROM (VALUES {values}) AS v(id,k) ORDER BY id"
            )
            assert query(sql) == expected, (sql, expected)

    month_ends = (
        "(VALUES (DATE '2024-01-31'),(DATE '2024-02-28'),(DATE '2024-02-29'),"
        "(DATE '2024-03-01'),(DATE '2024-03-31')) AS v(k)"
    )
    for bounds, expected in (
        ("INTERVAL '1 month' PRECEDING AND CURRENT ROW", [["1"], ["2"], ["3"], ["3"], ["3"]]),
        ("CURRENT ROW AND INTERVAL '1 month' FOLLOWING", [["3"], ["3"], ["2"], ["2"], ["1"]]),
    ):
        sql = f"SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN {bounds}) FROM {month_ends} ORDER BY k"
        assert query(sql) == expected, (sql, expected)


def run_windows(*, case, client, db, failed, literal, pin, query, root, typed, subcase=None):
    def basic_ranking():
        check_basic_window_ranking(query, client)

    def value_functions():
        check_basic_window_values(query, failed, client)

    def window_aggregates():
        check_basic_window_aggregates(query, client)

    def frame_semantics():
        check_basic_window_frames(query, failed)

    def bound_frames():
        check_basic_bound_window_frames(query, client)

    def result_types():
        check_basic_window_result_types(client, query)

    def distributed_ranking():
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

    def distributed_aggregate_windows():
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

    checks = {
        'basic_ranking': basic_ranking,
        'value_functions': value_functions,
        'window_aggregates': window_aggregates,
        'frame_semantics': frame_semantics,
        'bound_frames': bound_frames,
        'result_types': result_types,
        'distributed_ranking': distributed_ranking,
        'distributed_aggregate_windows': distributed_aggregate_windows,
    }
    if case in ('rank-window', 'mixed-window'):
        selected = ('distributed_ranking',)
    elif case == 'resident-windows':
        selected = (subcase,) if subcase else tuple(checks)
    else:
        selected = ('distributed_ranking', 'distributed_aggregate_windows')
    for check in selected:
        checks[check]()
