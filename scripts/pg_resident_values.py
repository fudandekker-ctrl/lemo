"""Resident PG values scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from datetime import datetime
from decimal import Decimal
from itertools import groupby, product
from pathlib import Path
import hashlib
import json
import math
import struct
from pg_native_query_checks import check_null_trunc_precision
from pg_resident_comparison import equal_cell
ROOT = Path(__file__).resolve().parents[1]
NUMERIC_INPUT_TYPES = ("SMALLINT", "INTEGER", "BIGINT", "NUMERIC(12,2)", "REAL", "DOUBLE PRECISION")


def _check_projections(query, source, cases, *, convert=None):
    """Check independent expressions on the same ordered rows, including NULLs."""
    columns = ", ".join(f"{expr} AS c{i}" for i, (expr, _) in enumerate(cases))
    sql = f"SELECT {columns} FROM {source}"
    rows = query(sql)
    assert all(len(row) == len(cases) for row in rows), (sql, rows)
    for index, (expr, expected) in enumerate(cases):
        actual = [row[index] for row in rows]
        if convert:
            actual = [convert(value) if value is not None else None for value in actual]
        assert actual == expected, (expr, index, actual, expected, sql)


def _check_single_row(query, source, cases, *, convert=None):
    # Bound SQL width and keep any failure local to a small group of expressions.
    for start in range(0, len(cases), 16):
        columns = [(expr, [expected]) for expr, expected in cases[start:start + 16]]
        _check_projections(query, source, columns, convert=convert)


def _typed_query(client, sql, width):
    rows, errors, description, _ = client.query(sql)
    assert not errors and description, (sql, errors)
    assert struct.unpack_from("!H", description)[0] == width, (sql, description)
    assert all(len(row) == width for row in rows), (sql, rows)
    fields = []
    offset = 2
    for _ in range(width):
        end = description.index(b"\0", offset)
        fields.append((description[offset:end], struct.unpack_from("!I", description, end + 7)[0]))
        offset = end + 19
    assert offset == len(description), (sql, description)
    return rows, fields


def check_basic_boolean_logic(query):
    pairs = (
        "(VALUES (1,TRUE,TRUE),(2,TRUE,FALSE),(3,TRUE,NULL),"
        "(4,FALSE,TRUE),(5,FALSE,FALSE),(6,FALSE,NULL),"
        "(7,NULL,TRUE),(8,NULL,FALSE),(9,NULL,NULL)) AS v(id,a,b)"
    )
    cases = [
        ("a AND b", ["t", "f", None, "f", "f", "f", None, "f", None]),
        ("a OR b", ["t", "t", "t", "t", "f", None, "t", None, None]),
        ("a = b", ["t", "f", None, "f", "t", None, None, None, None]),
        ("a IS NOT DISTINCT FROM b", ["t", "f", "f", "f", "t", "f", "f", "f", "t"]),
    ]
    _check_projections(query, f"{pairs} ORDER BY id", cases)
    sql = "SELECT NOT active FROM business.items WHERE id<3 ORDER BY id"
    actual = query(sql)
    assert actual == [[None], ["t"], ["f"]], (sql, actual)
    _check_projections(query, "(VALUES (1,TRUE),(2,FALSE),(3,NULL)) AS v(id,flag) ORDER BY id", (
        ("flag IS TRUE", ["t", "f", "f"]),
        ("flag IS NOT TRUE", ["f", "t", "t"]),
        ("flag IS FALSE", ["f", "t", "f"]),
        ("flag IS NOT FALSE", ["t", "f", "t"]),
        ("flag IS UNKNOWN", ["f", "f", "t"]),
        ("flag IS NOT UNKNOWN", ["t", "t", "f"]),
    ))
    triples = "(VALUES (1,TRUE,FALSE,NULL),(2,FALSE,TRUE,FALSE),(3,NULL,FALSE,TRUE)) AS v(id,a,b,c)"
    _check_projections(query, f"{triples} ORDER BY id", (
        ("a OR b AND c", ["t", "f", None]),
        ("(a OR b) AND c", [None, "f", None]),
        ("NOT a AND b", ["f", "t", "f"]),
        ("NOT (a AND b)", ["t", "t", "t"]),
    ))


def check_basic_typed_arithmetic(query, client):
    for expression, expected in (
        ("amount+3*4", "14"),
        ("(amount+3)*4", "20"),
        ("amount-3-4", "-5"),
        ("amount-(3-4)", "3"),
        ("amount/2*4", "4"),
        ("amount/(2*4)", "0.25"),
        ("amount+5%3", "4"),
        ("(amount+5)%3", "1"),
        ("amount*5%3", "1"),
        ("amount*(5%3)", "4"),
    ):
        sql = f"SELECT {expression} FROM orders WHERE user_id IN (0,2) ORDER BY user_id"
        rows = query(sql)
        assert len(rows) == 2 and rows[0] == [None] and len(rows[1]) == 1, (sql, rows)
        assert rows[1][0] is not None and Decimal(rows[1][0]) == Decimal(expected), (sql, rows, expected)

    for left_kind, right_kind in product(NUMERIC_INPUT_TYPES, repeat=2):
        left = f"CAST(amount AS {left_kind})"
        right = f"CAST(2 AS {right_kind})"
        columns = ", ".join(f"{left} {operator} {right} AS c{index}"
                            for index, operator in enumerate(("+", "-", "*", "/")))
        sql = f"SELECT {columns} FROM orders WHERE user_id<3 ORDER BY user_id"
        actual = query(sql)
        assert all(len(row) == 4 for row in actual), (sql, actual)
        values = [[Decimal(value) if value is not None else None for value in row] for row in actual]
        assert values == [[None] * 4, [3, -1, 2, Decimal("0.5")], [4, 0, 4, 1]], (sql, actual)

    # PG rejects division of a finite number by zero even for an IEEE floating overload.
    def check_zero_divisor(sql):
        rows, errors, _, _ = client.query(sql)
        assert not rows and errors and "division by zero" in errors[0]["M"].lower(), (sql, rows, errors)

    check_zero_divisor("SELECT amount::REAL / 0::REAL AS quotient "
                       "FROM orders WHERE user_id<3 ORDER BY user_id")
    sql = ("SELECT amount::REAL / 2::REAL AS quotient "
           "FROM orders WHERE user_id<3 ORDER BY user_id")
    rows, errors, description, _ = client.query(sql)
    assert not errors and description, (sql, errors)
    assert struct.unpack_from("!I", description, description.index(b"\0", 2) + 7)[0] == 700
    assert len(rows) == 3 and rows[0] == [None], (sql, rows)
    assert [float(row[0]) for row in rows[1:]] == [0.5, 1.0], (sql, rows)

    for kind, oid in zip(NUMERIC_INPUT_TYPES, (21, 23, 20, 1700, 700, 701)):
        numerator = f"CAST(amount AS {kind})"
        signed_sql = (f"SELECT +{numerator}, -{numerator} "
                      "FROM orders WHERE user_id IN (0,2) ORDER BY user_id")
        signed_rows, errors, description, _ = client.query(signed_sql)
        assert not errors and description, (signed_sql, errors)
        assert struct.unpack_from("!H", description)[0] == 2, (signed_sql, description)
        offset = 2
        for _ in range(2):
            end = description.index(b"\0", offset)
            assert struct.unpack_from("!I", description, end + 7)[0] == oid, (signed_sql, description)
            offset = end + 19
        assert len(signed_rows) == 2 and signed_rows[0] == [None, None], (signed_sql, signed_rows)
        assert [Decimal(value) for value in signed_rows[1]] == [2, -2], (signed_sql, signed_rows)
        denominator = f"CAST(4 AS {kind})"
        sql = (f"SELECT (-{numerator})/{denominator}, {numerator}/(-{denominator}), "
               f"(-{numerator})/(-{denominator}) FROM orders WHERE user_id IN (0,2) ORDER BY user_id")
        rows = query(sql)
        assert len(rows) == 2 and rows[0] == [None] * 3 and len(rows[1]) == 3, (sql, rows)
        assert [Decimal(value) for value in rows[1]] == [
            Decimal("-0.5"), Decimal("-0.5"), Decimal("0.5"),
        ], (sql, rows)

    for kind in ("BIGINT", "NUMERIC(12,2)", "DOUBLE PRECISION"):
        divisor = f"CAST(user_id-user_id AS {kind})"
        sql = (f"SELECT CAST(amount AS {kind})/{divisor}, CAST(-amount AS {kind})/{divisor}, "
               f"CAST(amount-amount AS {kind})/{divisor} "
               "FROM orders WHERE user_id IN (0,2) ORDER BY user_id")
        check_zero_divisor(sql)
        assert query(sql.replace("user_id IN (0,2)", "user_id=0")) == [[None] * 3], sql
        for value in ("amount", "-amount", "amount-amount"):
            check_zero_divisor(f"SELECT CAST({value} AS {kind})/{divisor} FROM orders WHERE user_id=2")

    for expression, expected in (
        ("day + {count}", "2026-10-24"),
        ("{count} + day", "2026-10-24"),
        ("day - {count}", "2026-10-22"),
    ):
        for count in ("id", "CAST(id AS SMALLINT)"):
            projection = expression.format(count=count)
            sql = f"SELECT {projection} FROM business.items WHERE id=1"
            actual, errors, description, _ = client.query(sql)
            assert not errors and actual == [[expected]] and description, (sql, actual, errors)
            field = description.index(b'\0', 2) + 1
            assert struct.unpack_from('!I', description, field + 6)[0] == 1082, (sql, description)
    for operator, day, days, expected in (
        ("+", "2024-02-28", "1", "2024-02-29"),
        ("+", "2024-02-29", "1", "2024-03-01"),
        ("-", "2024-03-01", "1", "2024-02-29"),
        ("+", "2024-12-31", "1", "2025-01-01"),
        ("-", "2025-01-01", "1", "2024-12-31"),
        ("+", "1900-02-28", "1", "1900-03-01"),
        ("+", "2000-02-28", "1", "2000-02-29"),
        ("-", "1900-03-01", "1", "1900-02-28"),
        ("-", "2000-03-01", "1", "2000-02-29"),
        ("+", "1969-12-31", "2", "1970-01-02"),
        ("-", "1970-01-02", "2", "1969-12-31"),
        ("+", "2024-03-01", "-1", "2024-02-29"),
        ("-", "2024-02-29", "-1", "2024-03-01"),
        ("+", "2024-02-29", "0", "2024-02-29"),
        ("-", "2024-02-29", "0", "2024-02-29"),
        ("+", "2024-02-29", "NULL", None),
        ("-", "2024-02-29", "NULL", None),
    ):
        date_value = f"(CASE WHEN amount IS NOT NULL THEN DATE '{day}' END)"
        day_count = f"CAST({days} AS INTEGER)"
        expressions = [f"{date_value} {operator} {day_count}"]
        if operator == "+":
            expressions.append(f"{day_count} + {date_value}")
        for expression in expressions:
            sql = f"SELECT {expression} FROM orders WHERE user_id<2 ORDER BY user_id"
            actual = query(sql)
            assert actual == [[None], [expected]], (sql, actual, expected)


def check_basic_arithmetic_errors(client, query):
    cases = (
        ("amount+'9223372036854775807'::BIGINT", ("overflow", "out of range")),
        ("'-9223372036854775808'::BIGINT-amount", ("overflow", "out of range")),
        ("amount*'9223372036854775807'::BIGINT", ("overflow", "out of range")),
        ("MOD(amount,user_id-user_id)", ("division by zero",)),
    )
    for expression, fragments in cases:
        sql = f"SELECT {expression} FROM orders WHERE user_id=2"
        rows, errors, _, _ = client.query(sql)
        assert not rows and errors, (sql, rows, errors)
        message = errors[0]["M"].lower()
        assert any(fragment in message for fragment in fragments), (sql, errors)
        assert query(f"SELECT {expression} FROM orders WHERE user_id=0") == [[None]], sql


def check_basic_typed_comparisons(query):
    cases = [
        (f"CAST(amount AS {left})", f"CAST(2 AS {right})",
         "orders WHERE user_id<4 ORDER BY user_id", [None, -1, 0, 1])
        for left, right in product(NUMERIC_INPUT_TYPES, repeat=2)
    ]
    cases.extend((
        ("active", "TRUE", "business.items WHERE id<3 ORDER BY id", [None, -1, 0]),
        ("active", "FALSE", "business.items WHERE id<3 ORDER BY id", [None, 0, 1]),
        ("TRUE", "active", "business.items WHERE id<3 ORDER BY id", [None, 1, 0]),
        ("FALSE", "active", "business.items WHERE id<3 ORDER BY id", [None, 0, -1]),
        ("label", "'你好!'", "business.items WHERE id<3 ORDER BY id", [None, -1, -1]),
        (
            "CASE amount WHEN 1 THEN ''::TEXT WHEN 2 THEN '你好' WHEN 3 THEN '你好!' END",
            "'你好'",
            "orders WHERE user_id<4 ORDER BY user_id",
            [None, -1, 0, 1],
        ),
        (
            "CASE amount WHEN 1 THEN DATE '2024-02-28' WHEN 2 THEN DATE '2024-02-29' "
            "WHEN 3 THEN DATE '2024-03-01' END",
            "DATE '2024-02-29'",
            "orders WHERE user_id<4 ORDER BY user_id",
            [None, -1, 0, 1],
        ),
    ))
    for lower, equal, upper, right in (
        ("TIME '00:00:00'", "TIME '00:00:00.000001'", "TIME '00:00:00.000002'", None),
        ("TIMESTAMP '2024-02-28 23:59:59.999999'", "TIMESTAMP '2024-02-29 00:00:00'",
         "TIMESTAMP '2024-03-01 00:00:00'", None),
        ("TIMESTAMPTZ '2024-02-28 23:59:59+00'", "TIMESTAMPTZ '2024-02-29 01:00:00+01'",
         "TIMESTAMPTZ '2024-02-29 00:00:01+00'", "TIMESTAMPTZ '2024-02-29 00:00:00+00'"),
        ("UUID '00000000-0000-0000-0000-000000000000'", "UUID '00000000-0000-0000-0000-000000000001'",
         "UUID '00000000-0000-0000-0000-000000000002'", None),
        (r"'\x'::BYTEA", r"'\x00'::BYTEA", r"'\x00ff'::BYTEA", None),
    ):
        left = f"CASE amount WHEN 1 THEN {lower} WHEN 2 THEN {equal} WHEN 3 THEN {upper} END"
        cases.append((left, right or equal, "orders WHERE user_id<4 ORDER BY user_id", [None, -1, 0, 1]))
    operators = ("=", "<>", "!=", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM")
    expected_by_ordering = {
        None: [None, None, None, None, None, None, None, "t", "f"],
        -1: ["f", "t", "t", "t", "t", "f", "f", "t", "f"],
        0: ["t", "f", "f", "f", "t", "f", "t", "f", "t"],
        1: ["f", "t", "t", "f", "f", "t", "t", "t", "f"],
    }
    # Keep all six right-hand numeric casts for each left-hand type.
    for (left, source), group in groupby(cases, key=lambda case: (case[0], case[2])):
        projections = []
        for _, right, _, ordering in group:
            for index, operator in enumerate(operators):
                expected = [expected_by_ordering[value][index] for value in ordering]
                projections.append((f"{left} {operator} {right}", expected))
        _check_projections(query, source, projections)


def check_exact_numeric_comparisons(query):
    for kind, lower, upper in (
        ("BIGINT", "9007199254740992", "9007199254740993"),
        ("NUMERIC(38,6)", "90000000000000000000000000000000.000001",
         "90000000000000000000000000000000.000002"),
    ):
        source = f"(VALUES (1,'{lower}'::{kind}),(2,'{upper}'::{kind}),(3,NULL)) AS v(id,x)"
        boundary = f"'{upper}'::{kind}"
        sql = (f"SELECT x<{boundary},x={boundary},x IS DISTINCT FROM {boundary} "
               f"FROM {source} ORDER BY id")
        actual = query(sql)
        assert actual == [["t", "f", "t"], ["f", "t", "f"], [None, None, "t"]], (sql, actual)
        sql = f"SELECT DISTINCT x FROM {source} ORDER BY x NULLS LAST"
        assert query(sql) == [[lower], [upper], [None]], sql


def check_float_special_values(query):
    for kind in ("REAL", "DOUBLE PRECISION"):
        source = (f"(VALUES (1,'NaN'::{kind}),(2,'Infinity'::{kind}),(3,'-Infinity'::{kind}),"
                  f"(4,'-0'::{kind}),(5,'0'::{kind}),(6,NULL::{kind})) AS v(id,x)")
        sql = f"SELECT id FROM {source} ORDER BY x NULLS LAST,id"
        assert query(sql) == [["3"], ["4"], ["5"], ["2"], ["1"], ["6"]], sql
        sql = (f"SELECT x = 'NaN'::{kind}, x > 'Infinity'::{kind}, x = '0'::{kind} "
               f"FROM {source} ORDER BY id")
        actual = query(sql)
        assert actual == [
            ["t", "t", "f"], ["f", "f", "f"], ["f", "f", "f"],
            ["f", "f", "t"], ["f", "f", "t"], [None, None, None],
        ], (sql, actual)


def check_typed_null_expressions(query, client):
    values = (
        "TRUE", "'你好'::TEXT", "DATE '2024-02-29'", "TIME '12:00:00.000001'",
        "TIMESTAMP '2024-02-29 12:00:00'", "TIMESTAMPTZ '2024-02-29 12:00:00+00'",
        "UUID '00000000-0000-0000-0000-000000000001'", r"'\x00ff'::BYTEA",
        *(f"2::{kind}" for kind in NUMERIC_INPUT_TYPES),
    )
    for kind, low, high in (
        *((kind, "-2", "1") for kind in NUMERIC_INPUT_TYPES),
        ("BOOLEAN", "false", "true"),
        ("TEXT", "你好", "你好!"),
        ("BYTEA", r"\x00", r"\x00ff"),
        ("DATE", "2024-02-28", "2024-02-29"),
        ("TIME", "00:00:00.000001", "00:00:00.000002"),
        ("TIMESTAMP", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00"),
        ("TIMESTAMPTZ", "2024-03-01 00:30:00+01", "2024-03-01 00:00:00+00"),
        ("UUID", "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"),
    ):
        lower = f"'{low}'::{kind}"
        upper = f"'{high}'::{kind}"
        source = f"(VALUES ({upper}),({lower}),({lower}),(NULL),(NULL)) AS v(x)"
        sql = f"SELECT COUNT(*),COUNT(x) FROM {source} GROUP BY x ORDER BY x NULLS LAST"
        actual = query(sql)
        assert actual == [["2", "2"], ["1", "1"], ["2", "0"]], (sql, actual)

        baseline = query(f"SELECT {lower},{upper}")
        assert len(baseline) == 1 and len(baseline[0]) == 2, (kind, baseline)
        low_value, high_value = baseline[0]
        assert low_value is not None and high_value is not None and low_value != high_value, (kind, baseline)
        distinct_sql = f"SELECT DISTINCT x FROM {source} ORDER BY x NULLS LAST"
        distinct_rows = query(distinct_sql)
        assert distinct_rows == [[low_value], [high_value], [None]], (distinct_sql, distinct_rows)
        all_sql = f"SELECT ALL x FROM {source} ORDER BY x NULLS LAST"
        all_rows = query(all_sql)
        assert all_rows == [[low_value], [low_value], [high_value], [None], [None]], (all_sql, all_rows)

        distinct_sql = (
            "SELECT a=b,a IS DISTINCT FROM b,a IS NOT DISTINCT FROM b "
            f"FROM (VALUES (1,{lower},{upper}),(2,{upper},{lower})) AS pairs(id,a,b) ORDER BY id"
        )
        rows, fields = _typed_query(client, distinct_sql, 3)
        assert rows == [["f", "t", "f"], ["f", "t", "f"]], (distinct_sql, rows)
        assert [oid for _, oid in fields] == [16] * 3, (distinct_sql, fields)

        count_sql = f"SELECT COUNT(*),COUNT(x),COUNT(DISTINCT x) FROM {source}"
        counts = query(count_sql)
        assert counts == [["5", "3", "2"]], (count_sql, counts)

    for value in values:
        left = f"CASE WHEN user_id IN (1,3) THEN {value} END"
        right = f"CASE WHEN user_id IN (2,3) THEN {value} END"
        source = f"(SELECT {left} AS a,{right} AS b,user_id FROM orders WHERE user_id<4) AS v"
        baseline, fields = _typed_query(client, f"SELECT {value} FROM orders WHERE user_id=1", 1)
        assert len(baseline) == 1 and baseline[0][0] is not None, (value, baseline)
        non_null = baseline[0][0]
        expected_oid = fields[0][1]

        sql = (
            "SELECT a=b,a IS DISTINCT FROM b,a IS NOT DISTINCT FROM b,a IS NULL,a IS NOT NULL,"
            "CASE a WHEN NULL THEN 'null arm' WHEN b THEN 'match' ELSE 'miss' END,"
            f"COALESCE(a,b),NULLIF(a,b) FROM {source} ORDER BY user_id"
        )
        rows, fields = _typed_query(client, sql, 8)
        assert rows == [
            [None, "f", "t", "t", "f", "miss", None, None],
            [None, "t", "f", "f", "t", "miss", non_null, non_null],
            [None, "t", "f", "t", "f", "miss", non_null, None],
            ["t", "f", "t", "f", "t", "match", non_null, None],
        ], (sql, rows, non_null)
        assert [oid for _, oid in fields] == [16] * 5 + [25, expected_oid, expected_oid], (sql, fields)

        distinct_sql = f"SELECT DISTINCT a FROM {source}"
        distinct_rows = query(distinct_sql)
        assert Counter(map(tuple, distinct_rows)) == Counter([(None,), (non_null,)]), (
            distinct_sql, distinct_rows,
        )
        distinct_pair = Counter({(None,): 1, (non_null,): 1})
        for operation, expected in (
            ("UNION", distinct_pair),
            ("UNION DISTINCT", distinct_pair),
            ("UNION ALL", Counter({(None,): 3, (non_null,): 3})),
            ("INTERSECT", distinct_pair),
            ("INTERSECT DISTINCT", distinct_pair),
            ("INTERSECT ALL", distinct_pair),
            ("EXCEPT", Counter()),
            ("EXCEPT DISTINCT", Counter()),
            ("EXCEPT ALL", distinct_pair),
        ):
            set_sql = f"SELECT a FROM {source} {operation} SELECT a FROM {source} WHERE user_id IN (1,2)"
            set_rows = query(set_sql)
            assert Counter(map(tuple, set_rows)) == expected, (set_sql, set_rows, expected)
        for predicate, expected in (
            ("", [["4", "2", "1"]]),
            (" WHERE a IS NULL", [["2", "0", "0"]]),
            (" WHERE FALSE", [["0", "0", "0"]]),
        ):
            count_sql = f"SELECT COUNT(*),COUNT(a),COUNT(DISTINCT a) FROM {source}{predicate}"
            counted_rows = query(count_sql)
            assert counted_rows == expected, (count_sql, counted_rows, expected)
        grouped_sql = f"SELECT a,COUNT(*),COUNT(a) FROM {source} GROUP BY a"
        grouped_rows = query(grouped_sql)
        assert Counter(map(tuple, grouped_rows)) == Counter([
            (None, "2", "0"), (non_null, "2", "2"),
        ]), (grouped_sql, grouped_rows)
        frame = "OVER (ORDER BY user_id ROWS UNBOUNDED PRECEDING)"
        window_count_sql = f"SELECT COUNT(*) {frame},COUNT(a) {frame} FROM {source} ORDER BY user_id"
        window_counts, fields = _typed_query(client, window_count_sql, 2)
        assert [oid for _, oid in fields] == [20, 20], (window_count_sql, fields)
        assert window_counts == [["1", "0"], ["2", "1"], ["3", "1"], ["4", "2"]], (
            window_count_sql, window_counts,
        )
        partition_sql = (
            f"SELECT user_id,ROW_NUMBER() OVER (PARTITION BY a ORDER BY user_id) "
            f"FROM {source} ORDER BY user_id"
        )
        partition_rows = query(partition_sql)
        assert partition_rows == [["0", "1"], ["1", "1"], ["2", "2"], ["3", "2"]], (
            partition_sql, partition_rows,
        )
        sql = (f"SELECT CASE user_id WHEN 1 THEN {value} END AS result,"
               f"CASE WHEN user_id=1 THEN {value} ELSE NULL END AS result "
               "FROM orders WHERE user_id<3 ORDER BY user_id")
        rows, fields = _typed_query(client, sql, 2)
        assert rows == [[None, None], [non_null, non_null], [None, None]], (sql, rows, non_null)
        assert fields == [(b"result", expected_oid)] * 2, (sql, fields)


def check_basic_conditionals(query):
    cases = [
        ("CASE amount WHEN 1 THEN 'one' ELSE 'other' END", ["other", "one", "other"]),
        ("CASE amount WHEN 1 THEN 'first' WHEN 1 THEN 'second' ELSE 'other' END",
         ["other", "first", "other"]),
        ("CASE amount WHEN NULL THEN 'null match' WHEN 1 THEN 'one' ELSE 'other' END",
         ["other", "one", "other"]),
        ("CASE amount WHEN 2 THEN 'two' END", [None, None, "two"]),
        ("CASE WHEN amount>=1 THEN 'first' WHEN amount=2 THEN 'second' ELSE 'other' END",
         ["other", "first", "first"]),
        ("CASE WHEN amount=1 THEN NULL::TEXT WHEN amount>=1 THEN 'later' ELSE 'other' END",
         ["other", None, "later"]),
        ("CASE WHEN NULL::BOOLEAN THEN 'first' WHEN amount=1 THEN 'one' ELSE 'other' END",
         ["other", "one", "other"]),
        ("CASE WHEN amount=1 THEN 'one' END", [None, "one", None]),
        ("CASE WHEN amount IS NULL THEN 'missing' ELSE 'present' END", ["missing", "present", "present"]),
        ("CASE amount WHEN 1 THEN 'one' WHEN 2 THEN 'two' END", [None, "one", "two"]),
        ("COALESCE(amount)", [None, "1", "2"]),
        ("COALESCE(amount,9)", ["9", "1", "2"]),
        ("COALESCE(amount,NULL::BIGINT)", [None, "1", "2"]),
        ("COALESCE(NULL::BIGINT,amount,9)", ["9", "1", "2"]),
        ("COALESCE(NULL::BIGINT,NULL::BIGINT,NULL::BIGINT)", [None, None, None]),
        ("NULLIF(amount,1)", [None, None, "2"]),
        ("NULLIF(1,amount)", ["1", None, "1"]),
        ("NULLIF(amount,NULL::BIGINT)", [None, "1", "2"]),
        ("amount BETWEEN 1 AND 2", [None, "t", "t"]),
        ("amount BETWEEN ASYMMETRIC 2 AND 1", [None, "f", "f"]),
        ("amount NOT BETWEEN ASYMMETRIC 2 AND 1", [None, "t", "t"]),
        ("amount BETWEEN 1 AND 1", [None, "t", "f"]),
        ("amount BETWEEN SYMMETRIC 2 AND 1", [None, "t", "t"]),
        ("amount NOT BETWEEN SYMMETRIC 2 AND 1", [None, "f", "f"]),
        ("amount BETWEEN SYMMETRIC NULL::BIGINT AND 1", [None, None, None]),
        ("amount BETWEEN SYMMETRIC 2 AND NULL::BIGINT", [None, None, None]),
        ("amount NOT BETWEEN SYMMETRIC NULL::BIGINT AND 1", [None, None, None]),
        ("amount NOT BETWEEN SYMMETRIC 2 AND NULL::BIGINT", [None, None, None]),
        ("amount BETWEEN NULL::BIGINT AND 1", [None, None, "f"]),
        ("amount BETWEEN 2 AND NULL::BIGINT", [None, "f", None]),
        ("amount NOT BETWEEN NULL::BIGINT AND 1", [None, None, "t"]),
        ("amount BETWEEN NULL::BIGINT AND NULL::BIGINT", [None, None, None]),
        ("amount NOT BETWEEN 1 AND 1", [None, "f", "t"]),
        ("amount IN (1,NULL)", [None, "t", None]),
        ("amount NOT IN (1,NULL)", [None, "f", None]),
        ("amount IN (1)", [None, "t", "f"]),
        ("amount NOT IN (1)", [None, "f", "t"]),
        ("amount IN (1,1,2)", [None, "t", "t"]),
        ("amount NOT IN (1,1,2)", [None, "f", "f"]),
        ("amount = ANY (ARRAY[1,NULL]::BIGINT[])", [None, "t", None]),
        ("amount <> ALL (ARRAY[1,NULL]::BIGINT[])", [None, "f", None]),
        ("amount = SOME (ARRAY[1,NULL]::BIGINT[])", [None, "t", None]),
        ("amount = ANY ('{1,NULL}'::BIGINT[])", [None, "t", None]),
        ("amount <> ALL ('{1,1}'::BIGINT[])", [None, "f", "t"]),
        ("amount = ANY ('[0:1]={1,2}'::BIGINT[])", [None, "t", "t"]),
        ("amount <> ALL ('{}'::BIGINT[])", ["t", "t", "t"]),
        ("amount = ANY (ARRAY[]::BIGINT[])", ["f", "f", "f"]),
        ("amount <> ALL (ARRAY[]::BIGINT[])", ["t", "t", "t"]),
        ("amount = ANY (ARRAY[NULL,NULL]::BIGINT[])", [None, None, None]),
        ("amount <> ALL (ARRAY[NULL,NULL]::BIGINT[])", [None, None, None]),
        ("GREATEST(amount,1)", ["1", "1", "2"]),
        ("LEAST(amount,1)", ["1", "1", "1"]),
    ]
    _check_projections(query, "orders WHERE user_id<3 ORDER BY user_id", cases)


def check_array_membership_rejections(client, query):
    for expression in (
        "amount = ANY (NULL::BIGINT[])",
        "amount <> ALL (ARRAY[[1,2],[3,4]]::BIGINT[])",
        "amount > ANY (ARRAY[1,2]::BIGINT[])",
        "amount = ALL (ARRAY[1,2]::BIGINT[])",
    ):
        sql = f"SELECT {expression} FROM orders WHERE user_id=1"
        rows, errors, description, _ = client.query(sql)
        assert not rows and not description and [error["C"] for error in errors] == ["0A000"], (sql, rows, errors)
        assert query("SELECT amount = ANY (ARRAY[1,2]::BIGINT[]) FROM orders WHERE user_id=1") == [["t"]]


def check_typed_membership(query):
    for low, high, candidate in (
        *((f"1::{kind}", f"2::{kind}", f"1::{kind}") for kind in NUMERIC_INPUT_TYPES),
        ("1::SMALLINT", "2::SMALLINT", "1::BIGINT"),
        ("1::INTEGER", "2::INTEGER", "1.00::NUMERIC(12,2)"),
        ("TRUE", "FALSE", "TRUE"),
        ("'你好'::TEXT", "'世界'::TEXT", "'你好'::TEXT"),
        ("DATE '2024-02-29'", "DATE '2024-03-01'", "DATE '2024-02-29'"),
        ("TIME '12:00:00.000001'", "TIME '12:00:00.000002'", "TIME '12:00:00.000001'"),
        ("TIMESTAMP '2024-02-29 12:00:00'", "TIMESTAMP '2024-03-01 12:00:00'",
         "TIMESTAMP '2024-02-29 12:00:00'"),
        ("TIMESTAMPTZ '2024-02-29 12:00:00+00'", "TIMESTAMPTZ '2024-02-29 12:00:01+00'",
         "TIMESTAMPTZ '2024-02-29 13:00:00+01'"),
        ("UUID '00000000-0000-0000-0000-000000000001'",
         "UUID '00000000-0000-0000-0000-000000000002'", "UUID '00000000-0000-0000-0000-000000000001'"),
        (r"'\x00'::BYTEA", r"'\xff'::BYTEA", r"'\x00'::BYTEA"),
    ):
        value = f"CASE amount WHEN 1 THEN {low} WHEN 2 THEN {high} END"
        for list_tail, with_null in (("NULL", True), (candidate, False)):
            literal_list = f"({candidate},{list_tail})"
            subquery = f"(SELECT x FROM (VALUES ({candidate}),({list_tail})) AS candidates(x))"
            predicates = (
                ("IN", literal_list, "t", "f"),
                ("NOT IN", literal_list, "f", "t"),
                ("IN", subquery, "t", "f"),
                ("NOT IN", subquery, "f", "t"),
                ("= ANY", subquery, "t", "f"),
                ("= SOME", subquery, "t", "f"),
                ("<> ALL", subquery, "f", "t"),
            )
            # Deterministic projections share the same three source rows. Keep
            # every predicate and its independent expected value in column order.
            columns = ", ".join(f"({value}) {operator} {right} AS c{index}"
                                for index, (operator, right, _, _) in enumerate(predicates))
            sql = f"SELECT {columns} FROM orders WHERE user_id<3 ORDER BY user_id"
            actual = query(sql)
            expected = [[None] * len(predicates),
                        [match for _, _, match, _ in predicates],
                        [None if with_null else miss for _, _, _, miss in predicates]]
            assert actual == expected, (sql, actual, expected)

        empty = f"(SELECT x FROM (VALUES ({candidate})) AS candidates(x) WHERE FALSE)"
        predicates = (
            ("IN", "f"), ("NOT IN", "t"), ("= ANY", "f"), ("= SOME", "f"), ("<> ALL", "t"),
        )
        columns = ", ".join(f"({value}) {operator} {empty} AS c{index}"
                            for index, (operator, _) in enumerate(predicates))
        sql = f"SELECT {columns} FROM orders WHERE user_id<3 ORDER BY user_id"
        actual = query(sql)
        expected = [[result for _, result in predicates] for _ in range(3)]
        assert actual == expected, (sql, actual, expected)


def check_typed_extrema(query, client):
    for low, high in (
        *((f"1::{kind}", f"2::{kind}") for kind in NUMERIC_INPUT_TYPES),
        ("FALSE", "TRUE"),
        ("'a'::TEXT", "'b'::TEXT"),
        ("DATE '2024-02-29'", "DATE '2024-03-01'"),
        ("TIME '12:34:56.123455'", "TIME '12:34:56.123456'"),
        ("TIMESTAMP '2024-02-29 23:59:59.999999'", "TIMESTAMP '2024-03-01 00:00:00'"),
        ("TIMESTAMPTZ '2024-03-01 01:00:00+02'", "TIMESTAMPTZ '2024-02-29 23:00:00.000001+00'"),
        ("UUID '00000000-0000-0000-0000-000000000001'",
         "UUID '00000000-0000-0000-0000-000000000002'"),
        (r"BYTEA '\x00'", r"BYTEA '\x00ff'"),
    ):
        source = (f"(VALUES (1,{low},{high}),(2,NULL,{low}),(3,{high},NULL),"
                  "(4,NULL,NULL)) AS v(id,a,b)")
        ordered_sql = (
            "SELECT a,b,COALESCE(a,b),COALESCE(b,a),NULLIF(a,b),NULLIF(b,a),"
            "GREATEST(a),GREATEST(a,NULL,b),LEAST(a),LEAST(a,NULL,b) "
            f"FROM {source} ORDER BY id"
        )
        rows, fields = _typed_query(client, ordered_sql, 10)
        assert len(rows) == 4, (ordered_sql, rows)
        low_value, high_value = rows[0][:2]
        assert low_value is not None and high_value is not None and low_value != high_value, rows
        assert [oid for _, oid in fields] == [fields[0][1]] * 10, (ordered_sql, fields)
        assert rows == [
            [low_value, high_value, low_value, high_value, low_value, high_value,
             low_value, high_value, low_value, low_value],
            [None, low_value, low_value, low_value, None, low_value, None, low_value, None, low_value],
            [high_value, None, high_value, high_value, high_value, None] + [high_value] * 4,
            [None] * 10,
        ], (ordered_sql, rows)
        for direction, expected, ranks in (
            ("ASC", [[low_value], [high_value], [None], [None]], [["1"], ["3"], ["2"], ["3"]]),
            ("DESC", [[None], [None], [high_value], [low_value]], [["4"], ["1"], ["3"], ["1"]]),
        ):
            sort_sql = f"SELECT a FROM {source} ORDER BY a {direction}"
            sorted_rows = query(sort_sql)
            assert sorted_rows == expected, (sort_sql, sorted_rows, expected)
            rank_sql = f"SELECT RANK() OVER (ORDER BY a {direction}) FROM {source} ORDER BY id"
            ranked_rows = query(rank_sql)
            assert ranked_rows == ranks, (rank_sql, ranked_rows, ranks)
        for operator, expected in (
            ("=", [["1", "11"], ["2", "10"]]),
            ("IS NOT DISTINCT FROM", [["1", "11"], ["2", "10"], ["3", "12"]]),
        ):
            join_sql = (
                f"SELECT l.id,r.id FROM (VALUES (1,{low}),(2,{high}),(3,NULL)) l(id,k) "
                f"JOIN (VALUES (10,{high}),(11,{low}),(12,NULL)) r(id,k) "
                f"ON l.k {operator} r.k ORDER BY l.id,r.id"
            )
            joined_rows = query(join_sql)
            assert joined_rows == expected, (join_sql, joined_rows, expected)
        between_sql = (
            f"SELECT a BETWEEN {low} AND {high}, b BETWEEN {low} AND {high}, "
            f"a BETWEEN ASYMMETRIC {high} AND {low}, "
            f"a BETWEEN SYMMETRIC {high} AND {low}, "
            f"a NOT BETWEEN {low} AND {high}, b NOT BETWEEN {low} AND {high}, "
            f"a NOT BETWEEN ASYMMETRIC {high} AND {low}, "
            f"a NOT BETWEEN SYMMETRIC {high} AND {low} FROM {source} ORDER BY id"
        )
        actual = query(between_sql)
        assert actual == [
            ["t", "t", "f", "t", "f", "f", "t", "f"],
            [None, "t", None, None, None, "f", None, None],
            ["t", None, "f", "t", "f", None, "t", "f"],
            [None, None, None, None, None, None, None, None],
        ], (between_sql, actual)


def check_basic_text_functions(query, failed):
    source = "business.items WHERE id=1"
    cases = [
        ("LOWER(label||'A')", "你好a"),
        ("UPPER(label||'a')", "你好A"),
        ("LOWER(label||'Éé')", "你好éé"),
        ("UPPER(label||'Éé')", "你好ÉÉ"),
        *(
            (f"{function}(SUBSTRING(label,1,0))", "")
            for function in ("LOWER", "UPPER", "REVERSE")
        ),
        ("LENGTH(label)", "2"),
        ("CHAR_LENGTH(label)", "2"),
        ("OCTET_LENGTH(label)", "6"),
        ("BIT_LENGTH(label)", "48"),
        *(
            (f"{function}(SUBSTRING(label,1,0))", "0")
            for function in ("LENGTH", "CHAR_LENGTH", "OCTET_LENGTH", "BIT_LENGTH")
        ),
        *(
            (f"{function}(label||'e'||CHR(769)||'😀')", expected)
            for function, expected in (
                ("LENGTH", "5"), ("CHAR_LENGTH", "5"), ("OCTET_LENGTH", "13"), ("BIT_LENGTH", "104"),
            )
        ),
        *(
            (f"{function}(' '||label||'  ')", expected)
            for function, expected in (
                ("LENGTH", "5"), ("CHAR_LENGTH", "5"), ("OCTET_LENGTH", "9"), ("BIT_LENGTH", "72"),
            )
        ),
        ("ASCII(label)", "20320"),
        ("ASCII('😀'||label)", "128512"),
        ("ASCII(SUBSTRING(label,1,0))", "0"),
        ("CHR(id+64)", "A"),
        ("CHR(id+20319)", "你"),
        ("CHR(id+128511)", "😀"),
        *(
            (f"CHR(id+{codepoint - 1})", chr(codepoint))
            for codepoint in (127, 128, 2047, 2048, 65535, 65536, 1114111)
        ),
        *(
            (f"ASCII(CHR(id+{codepoint - 1}))", str(codepoint))
            for codepoint in (127, 128, 2047, 2048, 65535, 65536, 1114111)
        ),
        ("CHR(NULL::INTEGER)", None),
        ("CHAR_LENGTH(label||'😀')", "3"),
        ("OCTET_LENGTH(label||'😀')", "10"),
        ("BIT_LENGTH(label||'😀')", "80"),
        ("BTRIM(' '||label||' ')", "你好"),
        ("BTRIM('x'||label||'x','x')", "你好"),
        ("LTRIM(' '||label)", "你好"),
        ("LTRIM('x'||label,'x')", "你好"),
        ("RTRIM(label||' ')", "你好"),
        ("RTRIM(label||'x','x')", "你好"),
        ("BTRIM('😀é😀'||label||'é😀é','é😀')", "你好"),
        ("LTRIM('😀é😀'||label||'é😀é','é😀')", "你好é😀é"),
        ("RTRIM('😀é😀'||label||'é😀é','é😀')", "😀é😀你好"),
        ("BTRIM('😀'||label||'é'||label||'😀','é😀')", "你好é你好"),
        ("LTRIM('😀'||label||'é'||label||'😀','é😀')", "你好é你好😀"),
        ("RTRIM('😀'||label||'é'||label||'😀','é😀')", "😀你好é你好"),
        ("BTRIM(label,'')", "你好"),
        ("LTRIM(label,'')", "你好"),
        ("RTRIM(label,'')", "你好"),
        ("BTRIM(label,'好你')", ""),
        ("LTRIM(label,'好你')", ""),
        ("RTRIM(label,'好你')", ""),
        *(
            (f"{function}({expression})", expected)
            for function in ("BTRIM", "LTRIM", "RTRIM")
            for expression, expected in (
                ("SUBSTRING(label,1,0)", ""),
                ("SUBSTRING(label,1,0)||'   '", ""),
                ("SUBSTRING(label,1,0)||CHR(9)", "\t"),
            )
        ),
        ("REPLACE(label,'好','!')", "你!"),
        ("REPLACE(label,'好','')", "你"),
        ("REPLACE(label,'x','!')", "你好"),
        ("STRPOS('éÉ'||label,'É')", "2"),
        ("STRPOS('é'||label,'É')", "0"),
        ("REPLACE('éÉ'||label||'Éé','É','!')", "é!你好!é"),
        ("REPLACE('é'||label,'É','!')", "é你好"),
        ("STRPOS(label,'好')", "2"),
        ("pg_catalog.strpos(label,'好')", "2"),
        ("STRPOS('😀'||label||'好','好')", "3"),
        ("STRPOS(label||'😀'||label,'😀你')", "3"),
        ("STRPOS('e'||CHR(769)||label||'é','é')", "5"),
        ("STRPOS('é'||label||'e'||CHR(769),'e'||CHR(769))", "4"),
        ("REPLACE('e'||CHR(769)||label||'é','é','!')", "e\u0301你好!"),
        ("REPLACE('é'||label||'e'||CHR(769),'e'||CHR(769),'!')", "é你好!"),
        ("STRPOS(label,NULL::TEXT)", None),
        ("REPLACE(label||'😀'||label,'好','!')", "你!😀你!"),
        ("REPLACE(label||'😀'||label,'😀','')", "你好你好"),
        ("REPLACE(label,'','!')", "你好"),
        ("REPLACE(SUBSTRING(label,1,0),'你','!')", ""),
        ("REPLACE(SUBSTRING(label,1,0),'','!')", ""),
        ("REPLACE(REPEAT(SUBSTRING(label,1,1),3),'你你','!')", "!你"),
        ("REPLACE(label,'你','你你')", "你你好"),
        ("REPLACE(label,NULL::TEXT,'!')", None),
        ("REPLACE(label,'好',NULL::TEXT)", None),
        ("REVERSE(label)", "好你"),
        ("REVERSE('😀'||label)", "好你😀"),
        ("LEFT('😀'||label,1)", "😀"),
        ("RIGHT(label||'😀',1)", "😀"),
        ("LEFT('😀'||label,-1)", "😀你"),
        ("RIGHT(label||'😀',-1)", "好😀"),
        ("LEFT('😀'||label,-3)", ""),
        ("RIGHT(label||'😀',-3)", ""),
        ("LEFT('😀'||label,-4)", ""),
        ("RIGHT(label||'😀',-4)", ""),
        ("LEFT('e'||CHR(769)||label,1)", "e"),
        ("LEFT('e'||CHR(769)||label,-2)", "e\u0301"),
        ("RIGHT(label||'e'||CHR(769),1)", "\u0301"),
        ("RIGHT(label||'e'||CHR(769),-2)", "e\u0301"),
        ("LEFT(label,NULL::INTEGER)", None),
        ("RIGHT(label,NULL::INTEGER)", None),
        ("LEFT(label,1)", "你"),
        ("RIGHT(label,1)", "好"),
        ("LEFT(label,-1)", "你"),
        ("RIGHT(label,-1)", "好"),
        ("LEFT(label,0)", ""),
        ("RIGHT(label,20)", "你好"),
        ("RIGHT(label,0)", ""),
        ("LEFT(label,20)", "你好"),
        *(
            (f"{function}({value},{count})", "")
            for function in ("LEFT", "RIGHT")
            for value, count in (("label", -2), ("label", -3), ("SUBSTRING(label,1,0)", 1))
        ),
        ("LPAD(label,3)", " 你好"),
        ("LPAD(label,3,'x')", "x你好"),
        ("RPAD(label,3)", "你好 "),
        ("RPAD(label,3,'x')", "你好x"),
        ("LPAD(label,1,'😀')", "你"),
        ("RPAD(label,1,'😀')", "你"),
        ("LPAD(label,5,'é😀')", "é😀é你好"),
        ("RPAD(label,5,'é😀')", "你好é😀é"),
        ("LPAD(label,0,'x')", ""),
        ("RPAD(label,-1,'x')", ""),
        ("LPAD(label,-1,'x')", ""),
        ("RPAD(label,0,'x')", ""),
        *(
            (f"{function}({arguments})", expected)
            for function in ("LPAD", "RPAD")
            for arguments, expected in (
                ("label,2,'😀'", "你好"),
                ("label,2", "你好"),
                ("'😀'||label,2", "😀你"),
                ("'😀'||label,2,'é'", "😀你"),
                ("SUBSTRING(label,1,0),3,'😀é'", "😀é😀"),
                ("SUBSTRING(label,1,0),2", "  "),
            )
        ),
        ("BTRIM(label,NULL::TEXT)", None),
        ("LTRIM(label,NULL::TEXT)", None),
        ("RTRIM(label,NULL::TEXT)", None),
        ("LPAD(label,NULL::INTEGER)", None),
        ("RPAD(label,NULL::INTEGER)", None),
        ("LPAD(label,NULL::INTEGER,'x')", None),
        ("RPAD(label,NULL::INTEGER,'x')", None),
        ("LPAD(label,3,NULL::TEXT)", None),
        ("RPAD(label,3,NULL::TEXT)", None),
        ("REPEAT(label,NULL::INTEGER)", None),
        ("REPEAT(label,2)", "你好你好"),
        ("REPEAT(label,0)", ""),
        ("REPEAT(label,-1)", ""),
        ("REPEAT(label||'😀',1)", "你好😀"),
        ("REPEAT(label||'😀',2)", "你好😀你好😀"),
        ("REPEAT(SUBSTRING(label,1,0),2)", ""),
        ("REPEAT(SUBSTRING(label,1,0),NULL::INTEGER)", None),
        ("CONCAT(label,NULL,'!')", "你好!"),
        ("CONCAT_WS('-',label,NULL,'x')", "你好-x"),
        ("CONCAT_WS('',label,NULL,'x')", "你好x"),
        ("CONCAT_WS('😀','',NULL,label,'')", "😀你好😀"),
        ("CONCAT_WS(label,'a',NULL,'','b')", "a你好你好b"),
        ("CONCAT_WS(label,'a',NULL,NULL,'b')", "a你好b"),
        ("CONCAT_WS(label,'',NULL,'')", "你好"),
        ("CONCAT_WS('😀',NULL,NULLIF(label,label),NULL)", ""),
        ("SUBSTRING(label,2)", "好"),
        ("SUBSTRING(label,NULL::INTEGER)", None),
        ("SUBSTRING(label FROM NULL::INTEGER)", None),
        ("SUBSTRING(SUBSTRING(label,1,0),1)", ""),
        ("SUBSTRING(SUBSTRING(label,1,0),1,2)", ""),
        ("SUBSTRING(SUBSTRING(label,1,0),NULL::INTEGER)", None),
        ("SUBSTRING(label FROM 1 FOR 1)", "你"),
        ("SUBSTRING(label FROM 2)", "好"),
        ("SUBSTRING(label FOR 1)", "你"),
        ("SUBSTRING(label FOR 0)", ""),
        ("SUBSTRING(label FOR 10)", "你好"),
        ("SUBSTRING(label FOR NULL::INTEGER)", None),
        ("SUBSTRING(label,1,1)", "你"),
        ("SUBSTRING(label,0,2)", "你"),
        ("SUBSTRING(label,4)", ""),
        ("SUBSTRING(label||'😀',-1)", "😀"),
        ("SUBSTRING(label||'😀' FROM -2 FOR 2)", "好😀"),
        ("SUBSTRING(label||'😀',2,0)", ""),
        ("SUBSTRING(label||'😀' FROM 2 FOR 10)", "好😀"),
        *(
            (expression, expected)
            for start, expected in ((3, "😀"), (4, ""))
            for expression in (
                f"SUBSTRING(label||'😀',{start})",
                f"SUBSTRING(label||'😀',{start},1)",
                f"SUBSTRING(label||'😀' FROM {start})",
                f"SUBSTRING(label||'😀' FROM {start} FOR 1)",
            )
        ),
        ("SUBSTRING('😀'||label,2,1)", "你"),
        ("SUBSTRING(label||'😀',3,1)", "😀"),
        ("STRPOS(label,'不存在')", "0"),
        ("STRPOS(label,'')", "1"),
        ("STRPOS(SUBSTRING(label,1,0),'你')", "0"),
        ("STRPOS(SUBSTRING(label,1,0),'')", "1"),
        ("STRPOS(SUBSTRING(label,1,0),NULL::TEXT)", None),
        ("label LIKE '你_'", "t"),
        ("label LIKE '_'", "f"),
        ("label LIKE '__'", "t"),
        ("label LIKE '你好%'", "t"),
        ("label LIKE '%好'", "t"),
        ("label LIKE '%你'", "f"),
        ("label LIKE '%你好%'", "t"),
        ("label LIKE '%%你好%%'", "t"),
        ("label LIKE '你%%好'", "t"),
        ("label LIKE '好%%你'", "f"),
        ("SUBSTRING(label,1,0) LIKE '%%'", "t"),
        ("(label||'A') LIKE '%a'", "f"),
        ("(label||'😀') LIKE '___'", "t"),
        ("(label||'e'||CHR(769)) LIKE '你好_'", "f"),
        ("(label||'e'||CHR(769)) LIKE '你好__'", "t"),
        ("(label||'e'||CHR(769)) NOT LIKE '你好__'", "f"),
        ("(label||'é') LIKE '你好_'", "t"),
        ("(label||'é') LIKE '你好__'", "f"),
        ("(label||'é') NOT LIKE '你好__'", "t"),
        ("label LIKE ''", "f"),
        ("SUBSTRING(label,1,0) LIKE ''", "t"),
        ("SUBSTRING(label,1,0) LIKE '%'", "t"),
        ("SUBSTRING(label,1,0) LIKE '_'", "f"),
        ("label ~~ '你_'", "t"),
        ("label !~~ '你_'", "f"),
        ("label LIKE NULL::TEXT", None),
        ("label NOT LIKE NULL::TEXT", None),
        ("label NOT LIKE '好%'", "t"),
        ("label NOT LIKE '你_'", "f"),
        ("(label||'_') LIKE '你!_' ESCAPE '!'", "f"),
        ("(label||'_') LIKE '%!_' ESCAPE '!'", "t"),
        ("(label||'%') NOT LIKE '%!_' ESCAPE '!'", "t"),
        ("(label||'!') LIKE '%!!' ESCAPE '!'", "t"),
        ("(label||'%') LIKE '%!%' ESCAPE '!'", "t"),
        (r"(label||'_') LIKE '%\_'", "t"),
        (r"(label||'x') LIKE '%\_'", "f"),
        (r"(label||'\x') LIKE '%\_' ESCAPE ''", "t"),
        ("label||'!'", "你好!"),
        ("CONCAT(label)", "你好"),
        ("CONCAT_WS('-',label)", "你好"),
        ("CONCAT_WS(label)", ""),
    ]
    for expression in (
        "TRIM(' '||label||' ')",
        "POSITION('好' IN label)",
        "TRIM(FROM ' '||label||' ')",
        "TRIM(BOTH FROM ' '||label||' ')",
        "TRIM(LEADING FROM ' '||label||' ')",
        "TRIM(TRAILING FROM ' '||label||' ')",
        "TRIM('x' FROM 'x'||label||'x')",
        "TRIM(BOTH 'x' FROM 'x'||label||'x')",
        "TRIM(LEADING 'x' FROM 'x'||label||'x')",
        "TRIM(TRAILING 'x' FROM 'x'||label||'x')",
    ):
        failed(f"SELECT {expression} FROM {source}", "0A000")

    _check_single_row(query, source, cases)
    _check_single_row(query, "business.items WHERE id=0", (
        ("label||'!'", None),
        ("CONCAT(label,'!')", "!"),
        ("CONCAT_WS('-',label,'!')", "!"),
        ("CONCAT_WS(label,'x','y')", None),
        ("CONCAT_WS(label)", None),
        ("LENGTH(label)", None),
        ("LOWER(label)", None),
        ("UPPER(label)", None),
        ("CHAR_LENGTH(label)", None),
        ("OCTET_LENGTH(label)", None),
        ("BIT_LENGTH(label)", None),
        ("ASCII(label)", None),
        *(
            (f"{function}({arguments})", None)
            for function in ("BTRIM", "LTRIM", "RTRIM")
            for arguments in ("label", "label,'x'")
        ),
        ("LPAD(label,3)", None),
        ("RPAD(label,3)", None),
        ("REPLACE(label,'x','y')", None),
        ("STRPOS(label,'x')", None),
        ("REVERSE(label)", None),
        ("LEFT(label,1)", None),
        ("RIGHT(label,1)", None),
        ("LPAD(label,3,'x')", None),
        ("RPAD(label,3,'x')", None),
        ("REPEAT(label,2)", None),
        ("SUBSTRING(label,1,1)", None),
        ("label LIKE '%'", None),
    ))


def check_basic_concat_arities(query, failed):
    # Include an empty but non-NULL value between surviving arguments.
    inputs = ("label", "NULL::TEXT", "''::TEXT")
    fixture_values = ("你好", None, "")
    source = " FROM business.items WHERE id=1"
    for start in range(1, 101, 8):
        projection = []
        expected = []
        for arity in range(start, min(start + 8, 101)):
            concat_args = [inputs[index % 3] for index in range(arity)]
            concat_values = [fixture_values[index % 3] for index in range(arity)]
            ws_args = ["'-'"] + concat_args[:-1]
            projection.extend((
                f"CONCAT({','.join(concat_args)}) AS c{arity}",
                f"CONCAT_WS({','.join(ws_args)}) AS w{arity}",
            ))
            expected.extend((
                "".join(value for value in concat_values if value is not None),
                "-".join(value for value in concat_values[:-1] if value is not None),
            ))
        sql = "SELECT " + ", ".join(projection) + source
        actual = query(sql)
        assert actual == [expected], (sql, actual, expected)

    for function, args in (
        ("CONCAT", ["label"] * 101),
        ("CONCAT_WS", ["'-'"] + ["label"] * 100),
    ):
        failed(f"SELECT {function}({','.join(args)}){source}", "54023")
    for expression in (
        "CONCAT(VARIADIC ARRAY[label,'x'])",
        "CONCAT_WS('-',VARIADIC ARRAY[label,'x'])",
    ):
        failed(f"SELECT {expression}{source}", "0A000")

    sql = "SELECT CONCAT(label,label),CONCAT_WS('-',label,label) FROM business.items WHERE id=0"
    actual = query(sql)
    assert actual == [["", ""]], (sql, actual)


def check_basic_concat_scalar_types(native_oracle):
    values = [
        *(f"CAST(amount AS {kind})" for kind in NUMERIC_INPUT_TYPES),
        "CASE WHEN amount IS NOT NULL THEN TRUE END",
        "CASE WHEN amount IS NOT NULL THEN FALSE END",
        "CASE WHEN amount IS NOT NULL THEN DATE '2024-02-29' END",
        "CASE WHEN amount IS NOT NULL THEN TIME '01:02:03.125' END",
        "CASE WHEN amount IS NOT NULL THEN TIMESTAMP '2024-02-29 01:02:03.125' END",
        "CASE WHEN amount IS NOT NULL THEN TIMESTAMPTZ '2024-02-29 01:02:03+00' END",
        "CASE WHEN amount IS NOT NULL THEN UUID '00000000-0000-0000-0000-000000000001' END",
    ]
    for value in values:
        for prefix in ("CONCAT('left',", "CONCAT_WS('|','left',"):
            sql = f"SELECT {prefix}{value},'right') AS result FROM orders WHERE user_id<2 ORDER BY user_id"
            native_oracle(sql)


def check_basic_aggregates(native_oracle, query):
    for expression in (
        "COUNT(*)",
        "COUNT(amount)",
        "COUNT(DISTINCT amount)",
        "COUNT(*) FILTER (WHERE amount IS NOT NULL)",
        "SUM(amount)",
        "AVG(amount)",
        "MIN(amount)",
        "MAX(amount)",
        "STDDEV_SAMP(amount)",
        "STDDEV_POP(amount)",
        "VAR_SAMP(amount)",
        "VAR_POP(amount)",
        "COVAR_SAMP(amount,user_id)",
        "COVAR_POP(amount,user_id)",
        "CORR(amount,user_id)",
        "REGR_AVGX(amount,user_id)",
        "REGR_AVGY(amount,user_id)",
        "REGR_COUNT(amount,user_id)",
        "BOOL_AND(amount>1)",
        "BOOL_OR(amount>1)",
        "EVERY(amount>1)",
        "STDDEV(amount)",
        "VARIANCE(amount)",
    ):
        projection = f"SELECT {expression} AS result FROM orders"
        reference = projection.replace("EVERY(", "BOOL_AND(").replace("STDDEV(", "STDDEV_SAMP(").replace("VARIANCE(", "VAR_SAMP(")
        native_oracle(f"{projection} WHERE user_id<4", reference=f"{reference} WHERE user_id<4",
                      floating_tolerance=1e-12)

        is_count = expression.startswith(("COUNT(", "REGR_COUNT("))
        empty_result = "0" if is_count else None
        null_input_result = "1" if expression == "COUNT(*)" else empty_result
        for predicate, expected in (("user_id<0", empty_result), ("user_id=0", null_input_result)):
            sql = f"{projection} WHERE {predicate}"
            actual = query(sql)
            assert actual == [[expected]], (sql, actual, expected)


def check_basic_aggregate_modifiers(query):
    source = " FROM (VALUES (1),(1),(3),(NULL::INTEGER)) AS v(x)"
    cases = [
        ("COUNT(DISTINCT x)", 2),
        ("SUM(DISTINCT x)", 4),
        ("AVG(DISTINCT x)", 2),
        ("MIN(DISTINCT x)", 1),
        ("MAX(DISTINCT x)", 3),
        ("COUNT(*) FILTER (WHERE x=1)", 2),
        ("SUM(x) FILTER (WHERE x=1)", 2),
        ("AVG(x) FILTER (WHERE x=3)", 3),
        ("MIN(x) FILTER (WHERE x>1)", 3),
        ("MAX(x) FILTER (WHERE x<3)", 1),
        ("SUM(x) FILTER (WHERE x IS NULL)", None),
        ("COUNT(DISTINCT x) FILTER (WHERE x<3)", 1),
        ("SUM(DISTINCT x) FILTER (WHERE x<3)", 1),
        ("AVG(DISTINCT x) FILTER (WHERE x IS NOT NULL)", 2),
        ("MIN(DISTINCT x) FILTER (WHERE x>1)", 3),
        ("MAX(DISTINCT x) FILTER (WHERE x<3)", 1),
        ("COUNT(ALL x)", 3),
        ("SUM(ALL x)", 5),
        ("AVG(ALL x) FILTER (WHERE x<3)", 1),
        ("MIN(ALL x)", 1),
        ("MAX(ALL x)", 3),
    ]
    for expression, expected in cases:
        sql = f"SELECT {expression} AS result{source}"
        actual = query(sql)
        wanted = [[None if expected is None else Decimal(expected)]]
        values = [[None if value is None else Decimal(value) for value in row] for row in actual]
        assert values == wanted, (sql, actual, wanted)

    for expression, expected in (
        ("COUNT(*)", "4"),
        ("COUNT(1)", "4"), ("COUNT(ALL 1)", "4"), ("COUNT(DISTINCT 1)", "1"),
        ("COUNT(NULL::INTEGER)", "0"), ("COUNT(ALL NULL::INTEGER)", "0"),
        ("COUNT(DISTINCT NULL::INTEGER)", "0"),
    ):
        sql = f"SELECT {expression}{source}"
        actual = query(sql)
        assert actual == [[expected]], (sql, actual, expected)
        empty_sql = sql + " WHERE FALSE"
        assert query(empty_sql) == [["0"]], empty_sql

    flags = " FROM (VALUES (2,TRUE),(7,FALSE),(11,NULL::BOOLEAN),(NULL,TRUE)) AS v(x,keep)"
    for expression, expected in (
        ("COUNT(*) FILTER (WHERE keep)", "2"),
        ("COUNT(x) FILTER (WHERE keep)", "1"),
        ("SUM(x) FILTER (WHERE keep)", "2"),
        ("SUM(x) FILTER (WHERE NOT keep)", "7"),
        ("SUM(x) FILTER (WHERE keep IS NULL)", "11"),
        ("COUNT(*) FILTER (WHERE NULL::BOOLEAN)", "0"),
        ("SUM(x) FILTER (WHERE NULL::BOOLEAN)", None),
    ):
        sql = "SELECT " + expression + flags
        actual = query(sql)
        assert actual == [[expected]], (sql, actual, expected)


    for aggregate, expected in (
        ("COUNT(DISTINCT x)", [["1", "1"], ["2", "0"], ["3", "0"]]),
        ("AVG(x)", [["1", "2"], ["2", None], ["3", None]]),
        ("MIN(x)", [["1", "2"], ["2", None], ["3", None]]),
        ("MAX(x)", [["1", "2"], ["2", None], ["3", None]]),
    ):
        sql = (
            f"SELECT g, {aggregate} FILTER (WHERE keep) "
            "FROM (VALUES (1,2,TRUE),(1,2,TRUE),(1,5,FALSE),"
            "(2,7,FALSE),(2,9,NULL::BOOLEAN),(3,NULL,TRUE)) v(g,x,keep) "
            "GROUP BY g ORDER BY g"
        )
        actual = query(sql)
        assert [row[0] for row in actual] == [row[0] for row in expected], (sql, actual)
        assert [
            None if row[1] is None else Decimal(row[1]) for row in actual
        ] == [
            None if row[1] is None else Decimal(row[1]) for row in expected
        ], (sql, actual, expected)

    for aggregate, mixed in (("BOOL_AND", "f"), ("BOOL_OR", "t"), ("EVERY", "f")):
        sql = (
            f"SELECT g, {aggregate}(flag) FILTER (WHERE keep) "
            "FROM (VALUES (1,TRUE,TRUE),(1,FALSE,TRUE),(1,NULL,TRUE),"
            "(2,TRUE,FALSE),(2,FALSE,NULL::BOOLEAN),(3,NULL,TRUE),"
            "(3,FALSE,FALSE),(4,TRUE,TRUE),(4,FALSE,FALSE)) v(g,flag,keep) "
            "GROUP BY g ORDER BY g"
        )
        expected = [["1", mixed], ["2", None], ["3", None], ["4", "t"]]
        assert query(sql) == expected, (sql, expected)

    for aggregate, single, pair in (
        ("STDDEV", None, math.sqrt(2)),
        ("STDDEV_SAMP", None, math.sqrt(2)),
        ("STDDEV_POP", 0, 1),
        ("VARIANCE", None, 2),
        ("VAR_SAMP", None, 2),
        ("VAR_POP", 0, 1),
    ):
        sql = (
            f"SELECT g, {aggregate}(x) FILTER (WHERE keep) "
            "FROM (VALUES (1,7,FALSE),(1,NULL,TRUE),(2,3,TRUE),(2,7,FALSE),"
            "(3,1,TRUE),(3,3,TRUE),(3,9,NULL::BOOLEAN)) v(g,x,keep) "
            "GROUP BY g ORDER BY g"
        )
        actual = query(sql)
        assert [row[0] for row in actual] == ["1", "2", "3"], (sql, actual)
        for (_, value), expected in zip(actual, (None, single, pair)):
            if expected is None:
                assert value is None, (sql, actual)
            else:
                assert value is not None and math.isclose(float(value), expected, rel_tol=1e-12), (sql, actual)

    for aggregate, expected in (
        ("COVAR_SAMP", [None, None, "4"]),
        ("COVAR_POP", [None, "0", "2"]),
        ("CORR", [None, "NaN", "1"]),
        ("REGR_AVGX", [None, "5", "7"]),
        ("REGR_AVGY", [None, "2", "3"]),
        ("REGR_COUNT", ["0", "1", "2"]),
    ):
        sql = (
            f"SELECT g, {aggregate}(y,x) FILTER (WHERE keep) "
            "FROM (VALUES (1,6,8,FALSE),(1,NULL,7,TRUE),(1,3,NULL,TRUE),"
            "(2,2,5,TRUE),(2,9,9,NULL::BOOLEAN),(2,3,NULL,TRUE),"
            "(3,2,5,TRUE),(3,4,9,TRUE),(3,9,9,FALSE),(3,NULL,7,TRUE)) v(g,y,x,keep) "
            "GROUP BY g ORDER BY g"
        )
        actual = query(sql)
        assert [row[0] for row in actual] == ["1", "2", "3"], (sql, actual)
        for (_, value), wanted in zip(actual, expected):
            if wanted == "NaN":
                assert value is not None and Decimal(value).is_nan(), (sql, actual)
            elif wanted is None:
                assert value is None, (sql, actual)
            else:
                assert value is not None and math.isclose(float(value), float(wanted), rel_tol=1e-12), (sql, actual)

    duplicate_flags = (
        " FROM (VALUES (2,FALSE),(2,TRUE),(2,TRUE),(6,NULL::BOOLEAN),"
        "(6,TRUE),(10,FALSE),(NULL,TRUE)) AS v(x,keep)"
    )
    for predicate, expected_values in (
        ("keep", ("2", "8", "4", "2", "6")),
        ("NOT keep", ("2", "12", "6", "2", "10")),
    ):
        for function, expected in zip(("COUNT", "SUM", "AVG", "MIN", "MAX"), expected_values):
            sql = f"SELECT {function}(DISTINCT x) FILTER (WHERE {predicate}){duplicate_flags}"
            rows = query(sql)
            assert len(rows) == 1 and len(rows[0]) == 1 and rows[0][0] is not None, (sql, rows)
            assert Decimal(rows[0][0]) == Decimal(expected), (sql, rows, expected)

    grouped = (
        " FROM (VALUES (1,2,TRUE),(1,7,FALSE),(2,11,FALSE),"
        "(2,13,NULL::BOOLEAN),(3,NULL::INTEGER,TRUE)) AS v(k,x,keep) GROUP BY k ORDER BY k"
    )
    for expression, expected in (
        ("COUNT(*)", [["1", "1"], ["2", "0"], ["3", "1"]]),
        ("COUNT(x)", [["1", "1"], ["2", "0"], ["3", "0"]]),
        ("SUM(x)", [["1", "2"], ["2", None], ["3", None]]),
    ):
        sql = f"SELECT k,{expression} FILTER (WHERE keep){grouped}"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)


    boolean_groups = (
        "(VALUES (1,TRUE),(1,TRUE),(1,FALSE),(1,NULL),"
        "(2,TRUE),(2,NULL),(3,FALSE),(3,NULL),(4,NULL)) AS v(k,x)"
    )
    for function, expected in (
        ("BOOL_AND", ["f", "t", "f", None]),
        ("BOOL_OR", ["t", "t", "f", None]),
        ("EVERY", ["f", "t", "f", None]),
    ):
        for modifier in ("ALL", "DISTINCT"):
            sql = f"SELECT {function}({modifier} x) FROM {boolean_groups} GROUP BY k ORDER BY k"
            actual = query(sql)
            assert actual == [[value] for value in expected], (sql, actual, expected)


def check_statistical_aggregate_modifiers(native_oracle):
    source = " FROM (VALUES (1,2),(1,2),(3,4),(4,NULL),(NULL,5)) AS v(x,y)"
    functions = [
        ("STDDEV_SAMP", "x"), ("STDDEV_POP", "x"),
        ("VAR_SAMP", "x"), ("VAR_POP", "x"),
        ("COVAR_SAMP", "x,y"), ("COVAR_POP", "x,y"), ("CORR", "x,y"),
        ("REGR_AVGX", "x,y"), ("REGR_AVGY", "x,y"), ("REGR_COUNT", "x,y"),
    ]
    for name, arguments in functions:
        native_oracle(
            f"SELECT {name}(ALL {arguments}) AS result{source}",
            reference=f"SELECT {name}({arguments}) AS result{source}",
            floating_tolerance=1e-12,
        )
    for name, arguments in (*functions, ("BOOL_AND", "x>1"), ("BOOL_OR", "x>1")):
        for expression in (f"{name}(DISTINCT {arguments})", f"{name}({arguments}) FILTER (WHERE y<5)"):
            native_oracle(f"SELECT {expression} AS result{source}", floating_tolerance=1e-12)
    for alias, canonical in (("STDDEV", "STDDEV_SAMP"), ("VARIANCE", "VAR_SAMP")):
        for arguments in (
            "(ALL x)",
            "(DISTINCT x)",
            "(x) FILTER (WHERE y<5)",
            "(DISTINCT x) FILTER (WHERE y<5)",
        ):
            native_oracle(
                f"SELECT {alias}{arguments} AS result{source}",
                reference=f"SELECT {canonical}{arguments} AS result{source}",
                floating_tolerance=1e-12,
            )


def check_basic_statistical_sample_sizes(query, client):
    one_value = "(VALUES (2::DOUBLE PRECISION),(NULL)) AS v(x)"
    one_pair = "(VALUES (2::DOUBLE PRECISION,5::DOUBLE PRECISION),(NULL,7),(3,NULL)) AS v(y,x)"
    no_pairs = "(VALUES (NULL::DOUBLE PRECISION,7::DOUBLE PRECISION),(3,NULL),(NULL,NULL)) AS v(y,x)"
    two_pairs = "(VALUES (2::DOUBLE PRECISION,5::DOUBLE PRECISION),(4,9),(NULL,7),(3,NULL)) AS v(y,x)"
    duplicate_pairs = (
        "(VALUES (3::DOUBLE PRECISION,3::DOUBLE PRECISION),(3,3),"
        "(3,9),(9,3),(NULL,12),(12,NULL)) AS v(y,x)"
    )
    for expression, expected in (
        ("STDDEV_SAMP(x)", None), ("STDDEV_POP(x)", None), ("STDDEV(x)", None),
        ("VAR_SAMP(x)", None), ("VAR_POP(x)", None), ("VARIANCE(x)", None),
        ("COVAR_SAMP(y,x)", None), ("COVAR_POP(y,x)", None), ("CORR(y,x)", None),
        ("REGR_AVGX(y,x)", None), ("REGR_AVGY(y,x)", None), ("REGR_COUNT(y,x)", "0"),
    ):
        sql = f"SELECT COUNT(*) AS n, {expression} AS result FROM {two_pairs} WHERE FALSE"
        rows, errors, description, _ = client.query(sql)
        assert not errors and rows == [["0", expected]], (sql, rows, errors, expected)
        assert struct.unpack_from("!H", description)[0] == 2, (sql, description)
        first_end = description.index(b'\0', 2)
        second_end = description.index(b'\0', first_end + 19)
        assert struct.unpack_from("!I", description, first_end + 7)[0] == 20, (sql, description)
        expected_oid = 20 if expression.startswith("REGR_COUNT(") else 701
        assert struct.unpack_from("!I", description, second_end + 7)[0] == expected_oid, (sql, description)

    all_null = "(VALUES (NULL::DOUBLE PRECISION),(NULL)) AS v(x)"
    for function in ("STDDEV_SAMP", "STDDEV_POP", "STDDEV", "VAR_SAMP", "VAR_POP", "VARIANCE"):
        sql = f"SELECT COUNT(*), {function}(x) FROM {all_null}"
        actual = query(sql)
        assert actual == [["2", None]], (sql, actual)

    for source, cases in (
        (one_value, (
            ("STDDEV_SAMP(x)", None), ("STDDEV_POP(x)", "0"),
            ("VAR_SAMP(x)", None), ("VAR_POP(x)", "0"),
            ("STDDEV(x)", None), ("VARIANCE(x)", None),
        )),
        (one_pair, (
            ("COVAR_SAMP(y,x)", None), ("COVAR_POP(y,x)", "0"), ("CORR(y,x)", "NaN"),
            ("REGR_AVGX(y,x)", "5"), ("REGR_AVGY(y,x)", "2"), ("REGR_COUNT(y,x)", "1"),
        )),
        (no_pairs, (
            ("COVAR_SAMP(y,x)", None), ("COVAR_POP(y,x)", None), ("CORR(y,x)", None),
            ("REGR_AVGX(y,x)", None), ("REGR_AVGY(y,x)", None), ("REGR_COUNT(y,x)", "0"),
        )),
        (two_pairs, (
            ("COVAR_SAMP(y,x)", "4"), ("COVAR_POP(y,x)", "2"), ("CORR(y,x)", "1"),
            ("REGR_AVGX(y,x)", "7"), ("REGR_AVGY(y,x)", "3"), ("REGR_COUNT(y,x)", "2"),
            ("COVAR_SAMP(x,y)", "4"), ("COVAR_POP(x,y)", "2"), ("CORR(x,y)", "1"),
            ("REGR_AVGX(x,y)", "3"), ("REGR_AVGY(x,y)", "7"), ("REGR_COUNT(x,y)", "2"),
        )),
        ("(VALUES (4::DOUBLE PRECISION,5::DOUBLE PRECISION),(2,9)) AS v(y,x)", (
            ("COVAR_SAMP(y,x)", "-4"),
            ("COVAR_POP(y,x)", "-2"),
            ("CORR(y,x)", "-1"),
        )),
        ("(VALUES (1::DOUBLE PRECISION,1::DOUBLE PRECISION),(4,2),(1,3)) AS v(y,x)", (
            ("COVAR_SAMP(y,x)", "0"),
            ("COVAR_POP(y,x)", "0"),
            ("CORR(y,x)", "0"),
        )),
        ("(VALUES (2::DOUBLE PRECISION,5::DOUBLE PRECISION),(2,9)) AS v(y,x)", (
            ("COVAR_SAMP(y,x)", "0"),
            ("COVAR_POP(y,x)", "0"),
            ("CORR(y,x)", "NaN"),
            ("CORR(x,y)", "NaN"),
        )),
        (duplicate_pairs, (
            ("REGR_COUNT(ALL y,x)", "4"), ("REGR_COUNT(DISTINCT y,x)", "3"),
            ("REGR_AVGX(ALL y,x)", "4.5"), ("REGR_AVGX(DISTINCT y,x)", "5"),
            ("REGR_AVGY(ALL y,x)", "4.5"), ("REGR_AVGY(DISTINCT y,x)", "5"),
        )),
    ):
        for expression, expected in cases:
            sql = f"SELECT {expression} FROM {source}"
            actual = query(sql)
            assert len(actual) == 1 and len(actual[0]) == 1, (sql, actual)
            value = actual[0][0]
            if expected == "NaN":
                assert value is not None and Decimal(value).is_nan(), (sql, actual)
                continue
            assert (None if value is None else Decimal(value)) == (
                None if expected is None else Decimal(expected)
            ), (sql, actual, expected)


def check_basic_typed_aggregates(client):
    aggregates = (
        ("COUNT(*)", "row_count"),
        ("COUNT(v)", "n"),
        ("COUNT(DISTINCT v)", "distinct_n"),
        ("SUM(v)", "total"),
        ("AVG(v)", "mean"),
        ("MIN(v)", "minimum"),
        ("MAX(v)", "maximum"),
    )
    inputs = (
        ("", "user_id<3", ("3", "2", "2", "3", "1.5", "1", "2")),
        ("", "user_id IN (0,7)", ("2", "0", "0", None, None, None, None)),
        ("", "user_id<0", ("0", "0", "0", None, None, None, None)),
        (" FILTER (WHERE user_id<>1)", "user_id<3", ("2", "1", "1", "2", "2", "2", "2")),
        (" FILTER (WHERE FALSE)", "user_id<3", ("0", "0", "0", None, None, None, None)),
    )
    for kind, input_oid, sum_oid in (
        ("SMALLINT", 21, 1700),
        ("INTEGER", 23, 1700),
        ("BIGINT", 20, 1700),
        ("NUMERIC(12,2)", 1700, 1700),
        ("REAL", 700, 701),
        ("DOUBLE PRECISION", 701, 701),
    ):
        expected_oids = (20, 20, 20, sum_oid, 701, input_oid, input_oid)
        for modifier, predicate, expected in inputs:
            projections = ", ".join(f"{expression}{modifier} AS {alias}" for expression, alias in aggregates)
            sql = (
                f"SELECT {projections} FROM "
                f"(SELECT user_id,CAST(amount AS {kind}) AS v FROM orders WHERE {predicate}) AS typed_input"
            )
            actual, errors, description, _ = client.query(sql)
            assert not errors and description, (sql, errors)
            assert len(actual) == 1 and len(actual[0]) == len(expected), (sql, actual)
            values = [None if value is None else Decimal(value) for value in actual[0]]
            wanted = [None if value is None else Decimal(value) for value in expected]
            assert values == wanted, (sql, actual, expected)
            assert struct.unpack_from('!H', description)[0] == len(expected_oids), (sql, description)
            offset = 2
            for oid in expected_oids:
                end = description.index(b'\0', offset)
                assert struct.unpack_from('!I', description, end + 7)[0] == oid, (sql, oid, description)
                offset = end + 19


        frame = "OVER (ORDER BY user_id ROWS UNBOUNDED PRECEDING)"
        window_oids = (20, 20, sum_oid, 701, input_oid, input_oid)
        for modifier, expected in (
            ("", [
                [1, 0, None, None, None, None],
                [2, 1, 1, 1, 1, 1],
                [3, 2, 3, Decimal("1.5"), 1, 2],
            ]),
            (" FILTER (WHERE user_id<>1)", [
                [1, 0, None, None, None, None],
                [1, 0, None, None, None, None],
                [2, 1, 2, 2, 2, 2],
            ]),
        ):
            projection = ", ".join(
                f"{expression}{modifier} {frame}"
                for expression in ("COUNT(*)", "COUNT(v)", "SUM(v)", "AVG(v)", "MIN(v)", "MAX(v)")
            )
            sql = (
                f"SELECT {projection} FROM "
                f"(SELECT user_id,CAST(amount AS {kind}) AS v FROM orders WHERE user_id<3) AS typed_input "
                "ORDER BY user_id"
            )
            rows, errors, description, _ = client.query(sql)
            assert not errors and description, (sql, errors)
            values = [[None if value is None else Decimal(value) for value in row] for row in rows]
            assert values == expected, (sql, rows, expected)
            assert struct.unpack_from("!H", description)[0] == len(window_oids), (sql, description)
            offset = 2
            for oid in window_oids:
                end = description.index(b"\0", offset)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, oid, description)
                offset = end + 19


def check_basic_non_numeric_aggregates(query, client):
    ordered_types = (
        ("TEXT", 25, "a", "b"),
        ("DATE", 1082, "2024-02-29", "2024-03-01"),
        ("TIME", 1083, "12:00:00.000001", "12:00:00.000002"),
        ("TIMESTAMP", 1114, "2024-02-29 00:00:00.000001", "2024-03-01 00:00:00.000002"),
        ("TIMESTAMPTZ", 1184, "2024-02-29 00:00:00.000001+00:00", "2024-03-01 00:00:00.000002+00:00"),
    )
    for kind, oid, low, high in ordered_types:
        source = f"(VALUES ('{high}'::{kind}),('{low}'::{kind}),(NULL)) AS v(x)"
        for function, non_null, filtered_value in (("MIN", low, high), ("MAX", high, low)):
            for projection, predicate, expected in (
                (f"{function}(x)", "", non_null),
                (f"{function}(x)", " WHERE x IS NULL", None),
                (f"{function}(x)", " WHERE FALSE", None),
                (f"{function}(x) FILTER (WHERE x='{filtered_value}'::{kind})", "", filtered_value),
                (f"{function}(x) FILTER (WHERE FALSE)", "", None),
            ):
                sql = f"SELECT {projection} FROM {source}{predicate}"
                tags = []
                actual, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and description, (sql, errors)
                assert tags == ["SELECT 1"], (sql, tags)
                assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
                end = description.index(b"\0", 2)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
                if kind == "TIMESTAMPTZ" and expected is not None:
                    assert len(actual) == 1 and len(actual[0]) == 1, (sql, actual)
                    assert datetime.fromisoformat(actual[0][0]) == datetime.fromisoformat(expected), (sql, actual)
                else:
                    assert actual == [[expected]], (sql, actual, expected)
        window_source = (
            f"(VALUES (1,NULL::{kind}),(2,'{high}'::{kind}),(3,'{low}'::{kind}),(4,NULL)) AS v(id,x)"
        )
        frame = "OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)"
        sql = f"SELECT x,MIN(x) {frame},MAX(x) {frame} FROM {window_source} ORDER BY id"
        actual = query(sql)
        assert len(actual) == 4, (sql, actual)
        high_value, low_value = actual[1][0], actual[2][0]
        assert high_value is not None and low_value is not None and high_value != low_value, (sql, actual)
        assert actual == [
            [None, None, None], [high_value, None, None],
            [low_value, high_value, high_value], [None, low_value, high_value],
        ], (sql, actual)
        filtered_sql = (
            f"SELECT MIN(x) FILTER (WHERE id<>2) {frame},MAX(x) FILTER (WHERE id<>2) {frame} "
            f"FROM {window_source} ORDER BY id"
        )
        filtered = query(filtered_sql)
        assert filtered == [
            [None, None], [None, None], [None, None], [low_value, low_value],
        ], (filtered_sql, filtered)
    count_only_types = (
        ("TRUE", "FALSE"),
        ("'\\x00'::BYTEA", "'\\x01'::BYTEA"),
        ("'00000000-0000-0000-0000-000000000001'::UUID", "'00000000-0000-0000-0000-000000000002'::UUID"),
    )
    for first, second in count_only_types:
        for function in ("MIN", "MAX"):
            sql = f"SELECT {function}(x) FROM (VALUES ({first}),({second})) AS v(x)"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42883"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
    for first, second in (
        *count_only_types,
        *((f"'{low}'::{kind}", f"'{high}'::{kind}") for kind, _, low, high in ordered_types),
    ):
        source = f"(VALUES ({first},TRUE),({second},FALSE),({first},TRUE),(NULL,TRUE)) AS v(x,keep)"
        for expression, non_null, filtered in (("COUNT(x)", "3", "2"), ("COUNT(DISTINCT x)", "2", "1")):
            for modifier, predicate, expected in (
                ("", "", non_null),
                ("", " WHERE x IS NULL", "0"),
                ("", " WHERE FALSE", "0"),
                (" FILTER (WHERE keep)", "", filtered),
                (" FILTER (WHERE FALSE)", "", "0"),
            ):
                sql = f"SELECT {expression}{modifier} FROM {source}{predicate}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == [[expected]], (sql, rows, errors)
                assert tags == ["SELECT 1"], (sql, tags)
                field_end = description.index(b"\0", 2)
                assert struct.unpack_from("!I", description, field_end + 7)[0] == 20, (sql, description)
        frame_source = f"(VALUES (1,NULL),(2,{first}),(3,{second}),(4,NULL)) AS v(id,x)"
        for modifier, expected in (
            ("", [["0"], ["0"], ["1"], ["2"]]),
            (" FILTER (WHERE id<>2)", [["0"], ["0"], ["0"], ["1"]]),
        ):
            sql = (
                f"SELECT COUNT(x){modifier} OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) "
                f"FROM {frame_source} ORDER BY id"
            )
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == expected, (sql, rows, errors)
            field_end = description.index(b"\0", 2)
            assert struct.unpack_from("!I", description, field_end + 7)[0] == 20, (sql, description)

    for expression, expected in (
        ("COUNT(ALL x)", "3"), ("SUM(ALL x)", "9"),
        ("MIN(ALL x)", "2"), ("MAX(ALL x)", "5"),
        ("BOOL_AND(ALL x>2)", "f"), ("BOOL_OR(ALL x>2)", "t"), ("EVERY(ALL x>2)", "f"),
    ):
        sql = f"SELECT {expression} OVER () FROM (VALUES (2),(2),(5),(NULL::INTEGER)) AS v(x)"
        assert query(sql) == [[expected]] * 4, (sql, expected)

    for function, unfiltered in (
        ("AVG", "3"), ("VAR_SAMP", "3"), ("VARIANCE", "3"), ("VAR_POP", "2"),
        ("STDDEV_SAMP", "1.732050807568877"), ("STDDEV", "1.732050807568877"),
        ("STDDEV_POP", "1.414213562373095"),
    ):
        for modifier, expected in (
            ("", unfiltered),
            (" FILTER (WHERE x<5)", "2" if function == "AVG" else "0"),
        ):
            sql = (
                f"SELECT {function}(ALL x){modifier} OVER () "
                "FROM (VALUES (2::DOUBLE PRECISION),(2),(5),(NULL)) AS v(x)"
            )
            rows, errors, description, _ = client.query(sql)
            assert not errors and len(rows) == 4, (sql, rows, errors)
            assert all(
                len(row) == 1 and row[0] is not None
                and abs(Decimal(row[0]) - Decimal(expected)) < Decimal("1e-12")
                for row in rows
            ), (sql, rows, expected)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert struct.unpack_from("!I", description, end + 7)[0] == 701, (sql, description)

    paired_source = (
        "(VALUES (2::DOUBLE PRECISION,5::DOUBLE PRECISION),(2,5),(5,8),(NULL,7),(3,NULL)) AS v(y,x)"
    )
    for function, expected in (
        ("COVAR_SAMP", "3"), ("COVAR_POP", "2"), ("CORR", "1"),
        ("REGR_AVGX", "6"), ("REGR_AVGY", "3"), ("REGR_COUNT", "3"),
    ):
        sql = f"SELECT {function}(ALL y,x) OVER () FROM {paired_source}"
        rows = query(sql)
        assert len(rows) == 5, (sql, rows)
        assert all(
            len(row) == 1 and row[0] is not None
            and abs(Decimal(row[0]) - Decimal(expected)) < Decimal("1e-12")
            for row in rows
        ), (sql, rows, expected)

    for function, one_pair, no_pairs, oid in (
        ("COVAR_SAMP", None, None, 701),
        ("COVAR_POP", "0", None, 701),
        ("CORR", "NaN", None, 701),
        ("REGR_AVGX", "8", None, 701),
        ("REGR_AVGY", "5", None, 701),
        ("REGR_COUNT", "1", "0", 20),
    ):
        for predicate, expected in (("y>2", one_pair), ("FALSE", no_pairs)):
            sql = f"SELECT {function}(y,x) FILTER (WHERE {predicate}) OVER () FROM {paired_source}"
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [[expected]] * 5, (sql, rows, errors)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)

    boolean_source = "(VALUES (1,NULL::BOOLEAN),(2,FALSE),(3,TRUE),(4,FALSE)) AS v(id,x)"
    for function, last in (("BOOL_AND", "f"), ("BOOL_OR", "t"), ("EVERY", "f")):
        sql = (
            f"SELECT {function}(x) FILTER (WHERE id<>2) "
            f"OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM {boolean_source} ORDER BY id"
        )
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert not errors and rows == [[None], [None], ["t"], [last]], (sql, rows, errors)
        assert tags == ["SELECT 4"], (sql, tags)
        assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
        end = description.index(b"\0", 2)
        assert struct.unpack_from("!I", description, end + 7)[0] == 16, (sql, description)

    for projection in ("COUNT(DISTINCT x)", "SUM(DISTINCT x)", "BOOL_AND(DISTINCT x>0)"):
        sql = f"SELECT {projection} OVER () FROM (VALUES (1),(1),(NULL::INTEGER)) AS v(x)"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
        assert not rows and description is None and not tags, (sql, rows, description, tags)
    assert query("SELECT COUNT(x) OVER () FROM (VALUES (1),(1),(NULL::INTEGER)) AS v(x)") == [
        ["2"], ["2"], ["2"],
    ]

    window_source = "(VALUES (1),(2),(3)) AS v(x)"
    for sql in (
        f"SELECT x FROM {window_source} WHERE ROW_NUMBER() OVER ()=1",
        f"SELECT COUNT(*) FROM {window_source} GROUP BY ROW_NUMBER() OVER ()",
        f"SELECT COUNT(*) FROM {window_source} HAVING ROW_NUMBER() OVER ()=1",
        f"SELECT x FROM {window_source} JOIN (VALUES (1)) AS w(y) ON ROW_NUMBER() OVER ()=1",
    ):
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["42P20"], (sql, errors)
        assert not rows and description is None and not tags, (sql, rows, description, tags)
    assert query(f"SELECT ROW_NUMBER() OVER (ORDER BY x) FROM {window_source} ORDER BY x") == [
        ["1"], ["2"], ["3"],
    ]

    for expression, expected in (
        ("ROW_NUMBER()", [["3"], ["2"], ["1"]]),
        ("RANK()", [["3"], ["2"], ["1"]]),
        ("DENSE_RANK()", [["3"], ["2"], ["1"]]),
        ("NTILE(3)", [["3"], ["2"], ["1"]]),
        ("SUM(x)", [["3"], ["2"], ["1"]]),
        ("LAG(x,1,-1)", [["3"], ["2"], ["1"]]),
        ("LEAD(x,1,-1)", [["2"], ["1"], ["3"]]),
    ):
        sql = f"SELECT x FROM {window_source} ORDER BY {expression} OVER (ORDER BY x) DESC"
        rows, errors, description, _ = client.query(sql)
        assert not errors and rows == expected, (sql, rows, errors)
        assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
        field_end = description.index(b"\0", 2)
        assert description[2:field_end] == b"x", (sql, description)
        assert struct.unpack_from("!I", description, field_end + 7)[0] == 23, (sql, description)

    named_window_sql = f"SELECT ROW_NUMBER() OVER w FROM {window_source}"
    for clause, sqlstate in (
        ("", "42704"),
        (" WINDOW w AS (ORDER BY x), w AS (ORDER BY x DESC)", "42P20"),
    ):
        sql = named_window_sql + clause
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == [sqlstate], (sql, errors)
        assert not rows and description is None and not tags, (sql, rows, description, tags)
    assert query(named_window_sql + " WINDOW w AS (ORDER BY x) ORDER BY x") == [
        ["1"], ["2"], ["3"],
    ]

    for inherited, base in (
        ("w PARTITION BY x", "PARTITION BY x"),
        ("w ORDER BY x DESC", "ORDER BY x"),
        ("w", "ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"),
    ):
        sql = f"SELECT SUM(x) OVER ({inherited}) FROM {window_source} WINDOW w AS ({base})"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["42P20"], (sql, errors)
        assert not rows and description is None and not tags, (sql, rows, description, tags)
    framed_window = (
        f"SELECT SUM(x) OVER w FROM {window_source} "
        "WINDOW w AS (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY x"
    )
    assert query(framed_window) == [["1"], ["3"], ["6"]]

    inherited_order = (
        "SELECT ROW_NUMBER() OVER ordered FROM (VALUES (1,0),(2,1),(3,0)) AS v(x,g) "
        "WINDOW base AS (PARTITION BY g), ordered AS (base ORDER BY x) ORDER BY x"
    )
    assert query(inherited_order) == [["1"], ["1"], ["2"]]
    inherited_frame = (
        f"SELECT SUM(x) OVER (base ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM {window_source} "
        "WINDOW base AS (ORDER BY x) ORDER BY x"
    )
    assert query(inherited_frame) == [["1"], ["3"], ["5"]]

    for expression in ("ROW_NUMBER()", "LAG(x)", "FIRST_VALUE(x)"):
        sql = (
            f"SELECT {expression} FILTER (WHERE x>1) OVER (ORDER BY x) "
            "FROM (VALUES (1),(2),(3)) AS v(x)"
        )
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
        assert not rows and description is None and not tags, (sql, rows, description, tags)
    filtered_window = (
        "SELECT COUNT(x) FILTER (WHERE x>1) OVER (ORDER BY x) "
        "FROM (VALUES (1),(2),(3)) AS v(x) ORDER BY x"
    )
    assert query(filtered_window) == [["0"], ["1"], ["2"]]

    for expression in (
        "COUNT(x ORDER BY x)", "SUM(x ORDER BY x)", "AVG(x ORDER BY x DESC)",
        "MIN(x ORDER BY x)", "MAX(x ORDER BY x DESC NULLS LAST)",
    ):
        sql = f"SELECT {expression} OVER () FROM (VALUES (1),(2),(3)) AS v(x)"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
        assert not rows and description is None and not tags, (sql, rows, description, tags)
    ordered_window = "SELECT SUM(x) OVER (ORDER BY x) FROM (VALUES (1),(2),(3)) AS v(x) ORDER BY x"
    assert query(ordered_window) == [["1"], ["3"], ["6"]]

    equivalent_instants = (
        "(VALUES (TIMESTAMPTZ '2024-02-29 23:00:00+00'),"
        "(TIMESTAMPTZ '2024-03-01 00:00:00+01'),"
        "(TIMESTAMPTZ '2024-03-01 00:00:00.000001+01'),(NULL)) AS v(x)"
    )
    for expression, expected in (("COUNT(x)", "3"), ("COUNT(DISTINCT x)", "2")):
        sql = f"SELECT {expression} FROM {equivalent_instants}"
        assert query(sql) == [[expected]], (sql, expected)

    byte_values = (
        r"(VALUES (BYTEA '\x'),(BYTEA '\x00'),(BYTEA '\x0000'),"
        r"(BYTEA '\x00ff'),(BYTEA '\x00'),(NULL)) AS v(x)"
    )
    for expression, expected in (("COUNT(x)", "5"), ("COUNT(DISTINCT x)", "4")):
        sql = f"SELECT {expression} FROM {byte_values}"
        assert query(sql) == [[expected]], (sql, expected)

    uuid_values = (
        "(VALUES (UUID 'abcdef00-0000-0000-0000-000000000001'),"
        "(UUID '{ABCDEF00-0000-0000-0000-000000000001}'),"
        "(UUID 'abcdef00000000000000000000000001'),"
        "(UUID 'abcdef00-0000-0000-0000-000000000002'),(NULL)) AS v(x)"
    )
    for expression, expected in (("COUNT(x)", "4"), ("COUNT(DISTINCT x)", "2")):
        sql = f"SELECT {expression} FROM {uuid_values}"
        assert query(sql) == [[expected]], (sql, expected)

    text_values = "(VALUES (''::TEXT),(' '),('你'),('你 '),('你'),(NULL)) AS v(x)"
    for expression, expected in (("COUNT(x)", "5"), ("COUNT(DISTINCT x)", "4")):
        sql = f"SELECT {expression} FROM {text_values}"
        assert query(sql) == [[expected]], (sql, expected)

    numeric_values = (
        "(VALUES (9007199254740992::NUMERIC(20,2)),"
        "(9007199254740993::NUMERIC(20,2)),"
        "(9007199254740993.0::NUMERIC(19,1)),(NULL)) AS v(x)"
    )
    for expression, expected in (("COUNT(x)", "3"), ("COUNT(DISTINCT x)", "2")):
        sql = f"SELECT {expression} FROM {numeric_values}"
        assert query(sql) == [[expected]], (sql, expected)

    for input_type in ("REAL", "DOUBLE PRECISION"):
        literals = ("-0", "0", "NaN", "NaN", "Infinity", "-Infinity")
        values = ",".join(f"('{literal}'::{input_type})" for literal in literals)
        for expression, expected in (("COUNT(x)", "6"), ("COUNT(DISTINCT x)", "4")):
            sql = f"SELECT {expression} FROM (VALUES {values},(NULL)) AS v(x)"
            assert query(sql) == [[expected]], (sql, expected)

    for source, conjunction, disjunction in (
        ("(VALUES (TRUE),(NULL)) AS v(x)", "t", "t"),
        ("(VALUES (FALSE),(NULL)) AS v(x)", "f", "f"),
        ("(VALUES (TRUE),(FALSE),(NULL)) AS v(x)", "f", "t"),
        ("(VALUES (NULL::BOOLEAN),(NULL)) AS v(x)", None, None),
        ("(SELECT x FROM (VALUES (TRUE)) AS b(x) WHERE NOT x) AS v", None, None),
    ):
        for function, expected in (
            ("BOOL_AND", conjunction), ("BOOL_OR", disjunction), ("EVERY", conjunction),
        ):
            sql = f"SELECT {function}(x) FROM {source}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == [[expected]], (sql, rows, errors, expected)
            assert tags == ["SELECT 1"], (sql, tags)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == 16, (sql, description)

    source = "(VALUES (TRUE,TRUE),(TRUE,TRUE),(FALSE,FALSE),(NULL::BOOLEAN,TRUE)) AS v(x,keep)"
    for function, mixed in (("BOOL_AND", "f"), ("BOOL_OR", "t"), ("EVERY", "f")):
        for arguments, expected in (
            ("(ALL x)", mixed),
            ("(DISTINCT x)", mixed),
            ("(x) FILTER (WHERE keep)", "t"),
            ("(DISTINCT x) FILTER (WHERE keep)", "t"),
            ("(x) FILTER (WHERE FALSE)", None),
        ):
            sql = f"SELECT {function}{arguments} FROM {source}"
            actual = query(sql)
            assert actual == [[expected]], (sql, actual, expected)


def check_basic_numeric_functions(native_oracle):
    source = " FROM orders WHERE user_id=2"
    for expression in (
        "ABS(0-user_id)",
        "ROUND(CAST(user_id AS DECIMAL(6,2)))",
        "ROUND(CAST(user_id AS DECIMAL(6,2)),1)",
        "FLOOR(user_id/3)",
        "CEIL(user_id/3)",
        "CEILING(user_id/3)",
        "TRUNC(user_id/3)",
        "MOD(user_id,3)",
        "GREATEST(user_id,3)",
        "LEAST(user_id,3)",
        "NULLIF(user_id,2)",
        "SQRT(CAST(user_id AS DOUBLE PRECISION))",
        "CBRT(CAST(user_id AS DOUBLE PRECISION))",
        "EXP(CAST(user_id AS DOUBLE PRECISION))",
        "LN(CAST(user_id AS DOUBLE PRECISION))",
        "LOG(CAST(user_id AS DOUBLE PRECISION))",
        "LOG10(CAST(user_id AS DOUBLE PRECISION))",
        "POW(CAST(user_id AS DOUBLE PRECISION),2)",
        "POWER(CAST(user_id AS DOUBLE PRECISION),2)",
    ):
        native_oracle(f"SELECT {expression} AS result{source}", floating_tolerance=1e-12)


def check_basic_numeric_overloads(query):
    cases = [
        ("ABS(CAST(0-user_id AS SMALLINT))", "2"),
        ("ABS(CAST(0-user_id AS INTEGER))", "2"),
        ("ABS(CAST(0-user_id AS DECIMAL(6,2)))", "2.00"),
        ("ABS(CAST(0-user_id AS REAL))", "2"),
        ("ABS(CAST(0-user_id AS DOUBLE PRECISION))", "2"),
        ("SIGN(0-user_id)", "-1"),
        ("SIGN(CAST(0-user_id AS DECIMAL(6,2)))", "-1"),
        ("SIGN(CAST(0-user_id AS DOUBLE PRECISION))", "-1"),
        ("FLOOR(user_id+0.75)", "2"),
        ("CEIL(user_id+0.75)", "3"),
        ("TRUNC(user_id+0.75)", "2"),
        ("TRUNC(user_id+0.75,1)", "2.7"),
        ("MOD(user_id+0.75,1.5)", "1.25"),
        ("user_id % 3", "2"),
        ("LOG(CAST(user_id AS NUMERIC),8::NUMERIC)", "3"),
    ]
    for expression, expected in cases:
        sql = f"SELECT {expression} AS result FROM orders WHERE user_id=2"
        actual = query(sql)
        assert len(actual) == 1 and len(actual[0]) == 1 and actual[0][0] is not None, (sql, actual)
        assert Decimal(actual[0][0]) == Decimal(expected), (sql, actual, expected)


def check_basic_unary_numeric_types(query):
    functions = [
        ("ABS", 1), ("SIGN", 1), ("FLOOR", 1), ("CEIL", 1), ("CEILING", 1),
        ("TRUNC", 1), ("SQRT", 1), ("CBRT", 1), ("EXP", math.e),
        ("LN", 0), ("LOG", 0), ("LOG10", 0),
    ]
    for kind in NUMERIC_INPUT_TYPES:
        columns = ", ".join(f"{name}(CAST(amount AS {kind})) AS c{index}"
                            for index, (name, _) in enumerate(functions))
        sql = f"SELECT {columns} FROM orders WHERE user_id<2 ORDER BY user_id"
        actual = query(sql)
        assert len(actual) == 2 and actual[0] == [None] * len(functions), (sql, actual)
        assert len(actual[1]) == len(functions), (sql, actual)
        for (name, expected), value in zip(functions, actual[1]):
            assert value is not None, (sql, name, actual)
            if name == "EXP":
                assert math.isclose(float(value), expected, rel_tol=1e-7), (sql, name, actual)
            else:
                assert Decimal(value) == expected, (sql, name, actual)

    for expression, expected in (
        ("ABS(-amount)", 1),
        ("SIGN(-amount)", -1),
        ("SIGN(amount-amount)", 0),
        ("SQRT(amount-amount)", 0),
        ("SQRT(amount*4)", 2),
        ("CBRT(amount-amount)", 0),
        ("CBRT(-amount*8)", -2),
        ("EXP(amount-amount)", 1),
        ("SQRT((amount*4)::REAL)", 2),
        ("CBRT((-amount*8)::REAL)", -2),
        *(
            (f"{function}(CAST({argument} AS {kind}))", expected)
            for kind in ("REAL", "DOUBLE PRECISION")
            for function, argument, expected in (
                ("SQRT", "amount*0.25", 0.5),
                ("CBRT", "amount*0.125", 0.5),
                ("CBRT", "-amount*0.125", -0.5),
            )
        ),
        *(
            (f"EXP(CAST({argument} AS {kind}))", expected)
            for kind in ("REAL", "DOUBLE PRECISION")
            for argument, expected in (("-amount", 1 / math.e), ("amount-amount", 1), ("amount", math.e))
        ),
        *(
            (f"{function}(CAST(amount AS {kind}))", 0)
            for kind in ("NUMERIC(4,2)", "REAL", "DOUBLE PRECISION")
            for function in ("LN", "LOG", "LOG10")
        ),
        ("LN((amount*2)::REAL)", math.log(2)),
        ("LOG((amount*100)::REAL)", 2),
        ("LOG10((amount*100)::REAL)", 2),
        ("LN(amount::NUMERIC*2)", math.log(2)),
        ("LN(amount::NUMERIC*0.5)", -math.log(2)),
        ("LOG(amount::NUMERIC*100)", 2),
        ("LOG(amount::NUMERIC*0.01)", -2),
        ("LOG10(amount::NUMERIC*100)", 2),
        ("LOG10(amount::NUMERIC*0.01)", -2),
        ("LOG10(amount::DOUBLE PRECISION*0.01)", -2),
        ("LN(amount::DOUBLE PRECISION*2)", math.log(2)),
        ("LN(amount::DOUBLE PRECISION*0.5)", -math.log(2)),
        ("LOG(amount::DOUBLE PRECISION*100)", 2),
        ("LOG(amount::DOUBLE PRECISION*0.01)", -2),
        ("LOG10(amount::DOUBLE PRECISION*100)", 2),
        ("LOG((amount*4)::NUMERIC,amount::NUMERIC*0.25)", -1),
    ):
        sql = f"SELECT {expression} FROM orders WHERE user_id<2 ORDER BY user_id"
        actual = query(sql)
        assert len(actual) == 2 and actual[0] == [None] and len(actual[1]) == 1, (sql, actual)
        assert actual[1][0] is not None and math.isclose(
            float(actual[1][0]), expected, rel_tol=1e-12, abs_tol=1e-12,
        ), (sql, actual, expected)


    for kind in ("REAL", "DOUBLE PRECISION"):
        source = f"(VALUES (1,'-0'::{kind}),(2,'0'::{kind}),(3,NULL)) AS v(id,x)"
        for function in ("ABS", "SIGN"):
            sql = f"SELECT {function}(x) FROM {source} ORDER BY id"
            actual = query(sql)
            assert len(actual) == 3 and all(len(row) == 1 for row in actual), (sql, actual)
            values = [None if value is None else Decimal(value) for (value,) in actual]
            assert values == [0, 0, None], (sql, actual)


def check_ieee_math_domains(query):
    cases = [("SQRT(-amount)", "NaN")]
    for name in ("LN", "LOG", "LOG10"):
        cases.extend(((f"{name}(-amount)", "NaN"), (f"{name}(amount-amount)", "-Infinity")))
    for expression, expected in cases:
        sql = f"SELECT {expression} FROM orders WHERE user_id<2 ORDER BY user_id"
        rows = query(sql)
        assert len(rows) == 2 and rows[0] == [None] and len(rows[1]) == 1 and rows[1][0] is not None, (sql, rows)
        value = Decimal(rows[1][0])
        if expected == "NaN":
            assert value.is_nan(), (sql, rows)
        else:
            assert value == Decimal(expected), (sql, rows, expected)


    special_values = (
        "(VALUES (1,'Infinity'::DOUBLE PRECISION),(2,'-Infinity'::DOUBLE PRECISION),"
        "(3,'NaN'::DOUBLE PRECISION),(4,NULL)) AS v(id,x)"
    )
    for function, negative_infinity in (
        ("SQRT", "NaN"), ("CBRT", "-Infinity"), ("EXP", "0"),
        ("LN", "NaN"), ("LOG", "NaN"), ("LOG10", "NaN"),
    ):
        sql = f"SELECT {function}(x) FROM {special_values} ORDER BY id"
        rows = query(sql)
        expected = ("Infinity", negative_infinity, "NaN", None)
        assert len(rows) == len(expected), (sql, rows)
        for (actual,), want in zip(rows, expected, strict=True):
            if want == "NaN":
                assert actual is not None and Decimal(actual).is_nan(), (sql, rows, expected)
            else:
                assert (None if actual is None else Decimal(actual)) == (
                    None if want is None else Decimal(want)
                ), (sql, rows, expected)


def check_basic_binary_numeric_types(query, client):
    check_null_trunc_precision(
        client, "SELECT TRUNC(CAST(amount AS NUMERIC),NULL::INTEGER) FROM orders WHERE user_id IN (0,2)"
    )
    cases = [
        ("MOD(CAST(amount AS SMALLINT),3::SMALLINT)", 2),
        ("MOD(CAST(amount AS INTEGER),3::INTEGER)", 2),
        ("MOD(amount,3::BIGINT)", 2),
        ("MOD(CAST(amount AS NUMERIC)+0.75,1.5::NUMERIC)", Decimal("1.25")),
        ("POWER(CAST(amount AS DOUBLE PRECISION),3::DOUBLE PRECISION)", 8),
        ("POW(CAST(amount AS DOUBLE PRECISION),3::DOUBLE PRECISION)", 8),
        ("POWER(CAST(amount AS NUMERIC),3::NUMERIC)", 8),
        ("POW(CAST(amount AS NUMERIC),3::NUMERIC)", 8),
        ("LOG(CAST(amount AS NUMERIC),8::NUMERIC)", 3),
        ("LOG(amount::NUMERIC*0.25,4::NUMERIC)", -2),
        ("LOG(amount::NUMERIC*0.25,0.125::NUMERIC)", 3),
        ("LOG(amount::NUMERIC*0.125,0.5::NUMERIC)", Decimal("0.5")),
        ("LOG(amount::NUMERIC*0.25,1::NUMERIC)", 0),
        ("LOG(amount::NUMERIC*2,0.5::NUMERIC)", Decimal("-0.5")),
        ("LOG(amount::NUMERIC*2,2::NUMERIC)", Decimal("0.5")),
        ("LOG(amount::NUMERIC,1::NUMERIC)", 0),
        ("LOG(amount::NUMERIC,NULL::NUMERIC)", None),
        ("LOG(NULL::NUMERIC,amount::NUMERIC)", None),
        ("LOG(NULL::NUMERIC,NULL::NUMERIC)", None),
        ("ROUND(CAST(amount AS NUMERIC)+13.5,-1)", 20),
        ("TRUNC(CAST(amount AS NUMERIC)+13.5,-1)", 10),
        ("ROUND(CAST(amount AS NUMERIC),NULL::INTEGER)", None),
    ]
    cases.extend(
        (f"{function}(CAST({base} AS {kind}),CAST({exponent} AS {kind}))", expected)
        for function, kind in product(("POWER", "POW"), ("NUMERIC", "DOUBLE PRECISION"))
        for base, exponent, expected in (
            ("amount", "0", 1),
            ("amount", "1", 2),
            ("amount-amount", "0", 1),
            ("amount-amount", "2", 0),
            ("amount-amount", "0.5", 0),
            ("amount", "-2", Decimal("0.25")),
            ("-amount", "3", -8),
            ("-amount", "2", 4),
            ("amount*2", "0.5", 2),
            ("amount*2", "-0.5", Decimal("0.5")),
            ("amount*0.125", "0.5", Decimal("0.5")),
            ("amount*0.125", "-0.5", 2),
            ("amount", "NULL", None),
        )
    )
    for expression, expected in cases:
        sql = f"SELECT {expression} AS result FROM orders WHERE user_id IN (0,2) ORDER BY user_id"
        actual = query(sql)
        assert len(actual) == 2 and all(len(row) == 1 for row in actual), (sql, actual)
        assert actual[0] == [None], (sql, actual)
        observed = None if actual[1][0] is None else Decimal(actual[1][0])
        assert observed == expected, (sql, actual, expected)
    for kind, increment, remainder in (
        ("SMALLINT", "3", "2"), ("INTEGER", "3", "2"), ("BIGINT", "3", "2"),
        ("NUMERIC(12,2)", "3.75", "2.75"),
    ):
        for dividend_sign, divisor_sign in (("-", ""), ("", "-"), ("-", "-")):
            left = f"CAST({dividend_sign}(amount+{increment}) AS {kind})"
            right = f"CAST({divisor_sign}3 AS {kind})"
            expected = Decimal(dividend_sign + remainder)
            for expression in (f"MOD({left},{right})", f"{left}%{right}"):
                sql = f"SELECT {expression} FROM orders WHERE user_id IN (0,2) ORDER BY user_id"
                rows = query(sql)
                assert len(rows) == 2 and rows[0] == [None] and len(rows[1]) == 1, (sql, rows)
                assert rows[1][0] is not None and Decimal(rows[1][0]) == expected, (sql, rows, expected)


        for dividend, divisor, expected in (
            ("amount", "2", Decimal(0)),
            ("amount", "NULL", None),
            ("amount", "3", Decimal(2)),
            ("-amount", "-3", Decimal(-2)),
            ("amount-amount", "3", Decimal(0)),
        ):
            left = f"CAST({dividend} AS {kind})"
            right = f"CAST({divisor} AS {kind})"
            for expression in (f"MOD({left},{right})", f"{left}%{right}"):
                sql = f"SELECT {expression} FROM orders WHERE user_id=2"
                actual = query(sql)
                assert len(actual) == 1 and len(actual[0]) == 1, (sql, actual)
                value = actual[0][0]
                assert (None if value is None else Decimal(value)) == expected, (sql, actual, expected)


def check_basic_rounding(query, client):
    half = "CASE amount WHEN 1 THEN 2.5::NUMERIC(4,1) WHEN 2 THEN -2.5::NUMERIC(4,1) END"
    tenth = "CASE amount WHEN 1 THEN 2.25::NUMERIC(4,2) WHEN 2 THEN -2.25::NUMERIC(4,2) END"
    tens = "CASE amount WHEN 1 THEN 15.5::NUMERIC(4,1) WHEN 2 THEN -15.5::NUMERIC(4,1) END"
    cases = [
        (f"ROUND({half})", "3", "-3"),
        (f"ROUND({half},0)", "3", "-3"),
        *(
            (
                f"ROUND(CAST(CASE amount WHEN 1 THEN 3.5 WHEN 2 THEN -3.5 END AS {kind}))",
                "4", "-4",
            )
            for kind in ("REAL", "DOUBLE PRECISION")
        ),
        (f"TRUNC({half})", "2", "-2"),
        (f"TRUNC({half},0)", "2", "-2"),
        (f"ROUND({tens},-1)", "20", "-20"),
        (f"TRUNC({tens},-1)", "10", "-10"),
        (f"ROUND({tenth},1)", "2.3", "-2.3"),
        (f"TRUNC({tenth},1)", "2.2", "-2.2"),
        (f"ROUND({tenth},3)", "2.25", "-2.25"),
        (f"TRUNC({tenth},3)", "2.25", "-2.25"),
        (f"FLOOR({half})", "2", "-3"),
        (f"CEIL({half})", "3", "-2"),
        (f"CEILING({half})", "3", "-2"),
        *(
            (
                f"{function}(CAST(CASE amount WHEN 1 THEN 2.00 WHEN 2 THEN -2.00 END AS {kind}))",
                "2", "-2",
            )
            for kind in ("NUMERIC(4,2)", "REAL", "DOUBLE PRECISION")
            for function in ("ROUND", "TRUNC", "FLOOR", "CEIL", "CEILING")
        ),
        *(
            (
                f"{function}(CAST(CASE amount WHEN 1 THEN 0.25 WHEN 2 THEN -0.25 END AS {kind}))",
                positive, negative,
            )
            for kind in ("NUMERIC(4,2)", "REAL", "DOUBLE PRECISION")
            for function, positive, negative in (
                ("TRUNC", "0", "0"), ("FLOOR", "0", "-1"),
                ("CEIL", "1", "0"), ("CEILING", "1", "0"),
            )
        ),
        *(
            (
                f"ROUND(CAST(CASE amount WHEN 1 THEN {value} WHEN 2 THEN -{value} END AS {kind}))",
                rounded, "-" + rounded,
            )
            for kind in ("NUMERIC(4,2)", "REAL", "DOUBLE PRECISION")
            for value, rounded in (("1.49", "1"), ("1.51", "2"))
        ),
        *(
            (f"{function}(CAST(({half}) AS {kind}))", positive, negative)
            for kind in ("REAL", "DOUBLE PRECISION")
            for function, positive, negative in (
                ("ROUND", "2", "-2"), ("TRUNC", "2", "-2"),
                ("FLOOR", "2", "-3"), ("CEIL", "3", "-2"), ("CEILING", "3", "-2"),
            )
        ),
    ]
    for expression, positive, negative in cases:
        sql = f"SELECT {expression} AS result FROM orders WHERE user_id<3 ORDER BY user_id"
        actual = query(sql)
        assert len(actual) == 3 and all(len(row) == 1 for row in actual), (sql, actual)
        values = [None if row[0] is None else Decimal(row[0]) for row in actual]
        assert values == [None, Decimal(positive), Decimal(negative)], (sql, actual)

    source = " FROM orders WHERE user_id IN (1,2) ORDER BY user_id"
    assert query(f"SELECT ROUND({tenth},NULL::INTEGER)" + source) == [[None], [None]]
    check_null_trunc_precision(client, f"SELECT TRUNC({tenth},NULL::INTEGER)" + source)


def check_basic_temporal_extract(query, failed):
    def check(field, expression, expected, source):
        sql = f"SELECT EXTRACT({field} FROM {expression}) AS result {source}"
        actual = query(sql)
        assert len(actual) == 1 and len(actual[0]) == 1 and actual[0][0] is not None, (sql, actual)
        assert Decimal(actual[0][0]) == Decimal(expected), (sql, actual, expected)

    for field, expected in (
        ("YEAR", "2026"), ("MONTH", "10"), ("DAY", "23"),
        ("QUARTER", "4"), ("DOY", "296"), ("DOW", "5"),
        ("ISODOW", "5"), ("WEEK", "43"), ("ISOYEAR", "2026"),
    ):
        check(field, "day", expected, "FROM business.items WHERE id=1")

    for value in ("TIME '12:00:00'", "TIMESTAMP '2024-02-29 12:00:00'"):
        expression = f"CASE WHEN amount IS NOT NULL THEN {value} END"
        failed(f"SELECT pg_catalog.date_part('hour', {expression}) FROM orders WHERE user_id=1", "0A000")
        check("HOUR", expression, "12", "FROM orders WHERE user_id=1")

    for value in ("INTERVAL '1 hour'", "TIME WITH TIME ZONE '12:00:00+02'"):
        expression = f"CASE WHEN amount IS NOT NULL THEN {value} END"
        failed(f"SELECT EXTRACT(HOUR FROM {expression}) FROM orders WHERE user_id=1", "0A000")
        failed(f"SELECT pg_catalog.extract('hour', {expression}) FROM orders WHERE user_id=1", "0A000")

    for literal in ("TIME '01:02:03.125'", "TIMESTAMP '1970-01-01 01:02:03.125'"):
        expression = f"CASE WHEN amount IS NOT NULL THEN {literal} END"
        for field, expected in (
            ("HOUR", "1"), ("MINUTE", "2"), ("SECOND", "3"),
            ("MILLISECONDS", "3125"), ("MICROSECONDS", "3125000"), ("EPOCH", "3723.125"),
        ):
            check(field, expression, expected, "FROM orders WHERE user_id=1")

    timestamp = "CASE WHEN amount IS NOT NULL THEN TIMESTAMP '2024-02-29 12:00:00' END"
    for field, expected in (
        ("YEAR", "2024"), ("MONTH", "2"), ("DAY", "29"),
        ("QUARTER", "1"), ("DOY", "60"), ("DOW", "4"),
        ("ISODOW", "4"), ("WEEK", "9"), ("ISOYEAR", "2024"),
    ):
        check(field, timestamp, expected, "FROM orders WHERE user_id=1")

    for field, literal, expected in (
        ("year", "DATE '2024-02-29'", "2024"),
        ("second", "TIME '01:02:03.125'", "3"),
        ("second", "TIMESTAMP '2024-02-29 01:02:03.125'", "3"),
    ):
        expression = f"CASE WHEN amount IS NOT NULL THEN {literal} END"
        for spelling in (field, field.upper(), field.capitalize()):
            sql = f"SELECT pg_catalog.extract('{spelling}', {expression}) FROM orders WHERE user_id=1"
            actual = query(sql)
            assert len(actual) == 1 and len(actual[0]) == 1 and actual[0][0] is not None, (sql, actual)
            assert Decimal(actual[0][0]) == Decimal(expected), (sql, actual, expected)

        null_field_sql = f"SELECT pg_catalog.extract(NULL::TEXT, {expression}) FROM orders WHERE user_id=1"
        actual = query(null_field_sql)
        assert actual == [[None]], (null_field_sql, actual)

        dynamic_field_sql = (
            f"SELECT pg_catalog.extract(CASE WHEN amount IS NOT NULL THEN '{field}' ELSE NULL END, "
            f"{literal}) FROM orders WHERE user_id=1"
        )
        failed(dynamic_field_sql, "0A000")

    for value in ("DATE '2024-02-29'", "TIME '12:00:00'", "TIMESTAMP '2024-02-29 12:00:00'"):
        calendar_or_time_field = "YEAR" if value.startswith("DATE") else "SECOND"
        for field in (calendar_or_time_field, "EPOCH"):
            sql = (f"SELECT EXTRACT({field} FROM CASE WHEN amount IS NOT NULL THEN {value} END) AS result "
                   "FROM orders WHERE user_id=0")
            actual = query(sql)
            assert actual == [[None]], (sql, actual)

    # The rejection and recovery probes above keep their own query boundaries.
    calendar_cases = []

    def add_extract(field, expression, expected):
        calendar_cases.append((f"EXTRACT({field} FROM {expression})", Decimal(expected)))

    for kind, time_suffix in (("DATE", ""), ("TIMESTAMP", " 00:00:00")):
        for day, decade, century, millennium in (
            ("1999-12-31", "199", "20", "2"),
            ("2000-01-01", "200", "20", "2"),
            ("2001-01-01", "200", "21", "3"),
        ):
            expression = f"CASE WHEN amount IS NOT NULL THEN {kind} '{day}{time_suffix}' END"
            for field, expected in (("DECADE", decade), ("CENTURY", century), ("MILLENNIUM", millennium)):
                add_extract(field, expression, expected)

    for kind, suffix in (("DATE", ""), ("TIMESTAMP", " 12:00:00")):
        for day, quarter in (
            ("2024-03-31", "1"), ("2024-04-01", "2"),
            ("2024-06-30", "2"), ("2024-07-01", "3"),
            ("2024-09-30", "3"), ("2024-10-01", "4"),
            ("2024-12-31", "4"), ("2025-01-01", "1"),
        ):
            expression = f"CASE WHEN amount IS NOT NULL THEN {kind} '{day}{suffix}' END"
            add_extract("QUARTER", expression, quarter)

    for kind, suffix in (("DATE", ""), ("TIMESTAMP", " 00:00:00")):
        for day, calendar_year, iso_year, week in (
            ("2018-12-30", "2018", "2018", "52"),
            ("2018-12-31", "2018", "2019", "1"),
            ("2021-01-01", "2021", "2020", "53"),
            ("2021-01-03", "2021", "2020", "53"),
            ("2021-01-04", "2021", "2021", "1"),
        ):
            expression = f"CASE WHEN amount IS NOT NULL THEN {kind} '{day}{suffix}' END"
            for field, expected in (("YEAR", calendar_year), ("ISOYEAR", iso_year), ("WEEK", week)):
                add_extract(field, expression, expected)
    for kind, suffix in (("DATE", ""), ("TIMESTAMP", " 12:00:00")):
        for day, dow, iso_dow in (
            ("2024-03-03", "0", "7"),
            ("2024-03-04", "1", "1"),
            ("2024-03-05", "2", "2"),
            ("2024-03-06", "3", "3"),
            ("2024-03-07", "4", "4"),
            ("2024-03-08", "5", "5"),
            ("2024-03-09", "6", "6"),
        ):
            expression = f"CASE WHEN amount IS NOT NULL THEN {kind} '{day}{suffix}' END"
            add_extract("DOW", expression, dow)
            add_extract("ISODOW", expression, iso_dow)

    for kind, suffix in (("DATE", ""), ("TIMESTAMP", " 23:59:59.999999")):
        for day, day_of_year in (
            ("2023-12-31", "365"),
            ("2024-01-01", "1"),
            ("2024-12-31", "366"),
            ("2025-01-01", "1"),
        ):
            expression = f"CASE WHEN amount IS NOT NULL THEN {kind} '{day}{suffix}' END"
            add_extract("DOY", expression, day_of_year)

    for kind, suffix in (("DATE", ""), ("TIMESTAMP", " 12:00:00")):
        for day, month, month_day, year_day in (
            ("1900-02-28", "2", "28", "59"),
            ("1900-03-01", "3", "1", "60"),
            ("2000-02-28", "2", "28", "59"),
            ("2000-02-29", "2", "29", "60"),
            ("2000-03-01", "3", "1", "61"),
        ):
            expression = f"CASE WHEN amount IS NOT NULL THEN {kind} '{day}{suffix}' END"
            for field, expected in (("MONTH", month), ("DAY", month_day), ("DOY", year_day)):
                add_extract(field, expression, expected)

    for field, literal, expected in (
        ("DOW", "DATE '2024-03-03'", "0"),
        ("ISODOW", "DATE '2024-03-03'", "7"),
        ("DOY", "DATE '2000-03-01'", "61"),
        ("DOY", "DATE '1900-03-01'", "60"),
        ("EPOCH", "TIME '00:00:00'", "0"),
        ("EPOCH", "DATE '1969-12-31'", "-86400"),
        ("EPOCH", "DATE '1970-01-01'", "0"),
        ("JULIAN", "DATE '1970-01-01'", "2440588"),
        ("JULIAN", "DATE '2000-01-01'", "2451545"),
        ("JULIAN", "TIMESTAMP '1969-12-31 18:00:00'", "2440587.75"),
        ("JULIAN", "TIMESTAMP '2000-01-01 12:00:00'", "2451545.5"),
        ("EPOCH", "DATE '1970-01-02'", "86400"),
        ("EPOCH", "TIMESTAMP '1969-12-31 23:59:59.999999'", "-0.000001"),
        ("MICROSECONDS", "TIME '23:59:59.999999'", "59999999"),
        ("MILLISECONDS", "TIME '23:59:59.999000'", "59999"),
        ("SECOND", "TIME '23:59:59.999999'", "59"),
        *(
            (field, f"{prefix}{clock}'", expected)
            for prefix in ("TIME '", "TIMESTAMP '2024-02-29 ")
            for field, clock, expected in (
                ("HOUR", "12:59:59.999999", "12"),
                ("MINUTE", "12:59:59.999999", "59"),
                ("SECOND", "12:59:59.999999", "59"),
                ("HOUR", "13:00:00", "13"),
                ("MINUTE", "13:00:00", "0"),
                ("SECOND", "13:00:00", "0"),
            )
        ),
        ("SECOND", "TIMESTAMP '1969-12-31 23:59:59.999999'", "59"),
        ("MICROSECONDS", "TIMESTAMP '1969-12-31 23:59:59.999999'", "59999999"),
        ("MILLISECONDS", "TIMESTAMP '1969-12-31 23:59:59.999000'", "59999"),
        ("SECOND", "TIMESTAMP '1970-01-01 00:00:00'", "0"),
    ):
        add_extract(field, f"CASE WHEN amount IS NOT NULL THEN {literal} END", expected)

    _check_single_row(query, "orders WHERE user_id=1", calendar_cases, convert=Decimal)


def check_basic_prepared_statement(query, failed):
    prepared_catalog = (
        "SELECT name,parameter_types::TEXT,from_sql FROM pg_catalog.pg_prepared_statements "
        "WHERE name='basic_lookup'"
    )
    assert query(prepared_catalog) == []
    prepared_metadata = (
        "SELECT statement,prepare_time FROM pg_catalog.pg_prepared_statements "
        "WHERE name='basic_lookup'"
    )
    declaration = "PREPARE basic_lookup(bigint) AS SELECT amount FROM orders WHERE user_id=$1"
    query(declaration)
    try:
        assert query(prepared_catalog) == [["basic_lookup", "{bigint}", "t"]]
        metadata = query(prepared_metadata)
        assert len(metadata) == 1, metadata
        statement, prepare_time = metadata[0]
        assert statement == declaration and prepare_time, metadata
        failed("PREPARE basic_lookup(bigint) AS SELECT user_id FROM orders WHERE user_id=$1", "42P05")
        for argument, expected in (
            ("1", [["1"]]),
            ("2", [["2"]]),
            ("1 + 1", [["2"]]),
            ("CAST(1 AS SMALLINT)", [["1"]]),
            ("0", [[None]]),
            ("NULL", []),
        ):
            sql = f"EXECUTE basic_lookup({argument})"
            actual = query(sql)
            assert actual == expected, (sql, actual, expected)
        assert query(prepared_catalog) == [["basic_lookup", "{bigint}", "t"]]
        assert query(prepared_metadata) == metadata
    finally:
        query("DEALLOCATE PREPARE basic_lookup")
    failed("EXECUTE basic_lookup(1)", "26000")
    failed("DEALLOCATE PREPARE basic_lookup", "26000")
    assert query(prepared_catalog) == []

    query("PREPARE basic_lookup(text) AS SELECT $1 FROM orders WHERE user_id=1")
    try:
        assert query(prepared_catalog) == [["basic_lookup", "{text}", "t"]]
        assert query("EXECUTE basic_lookup('rebound')") == [["rebound"]]
        assert query("EXECUTE basic_lookup(NULL)") == [[None]]
    finally:
        query("DEALLOCATE basic_lookup")
    assert query(prepared_catalog) == []

    query("PREPARE basic_inferred_lookup AS SELECT amount FROM orders WHERE user_id=$1")
    try:
        assert query("SELECT parameter_types::TEXT FROM pg_catalog.pg_prepared_statements "
                     "WHERE name='basic_inferred_lookup'") == [["{bigint}"]]
        failed("EXECUTE basic_inferred_lookup", "42601")
        failed("EXECUTE basic_inferred_lookup(1,2)", "42601")
        failed("EXECUTE basic_inferred_lookup('invalid_bigint')", "22P02")
        failed("EXECUTE basic_inferred_lookup(TRUE)", "42804")
        failed("EXECUTE basic_inferred_lookup('9223372036854775808')", "22003")
        assert query("EXECUTE basic_inferred_lookup('1')") == [["1"]]
        assert query("EXECUTE basic_inferred_lookup(1)") == [["1"]]
        assert query("EXECUTE basic_inferred_lookup(NULL)") == []
    finally:
        query("DEALLOCATE basic_inferred_lookup")

    for signature in ("", "(text,integer)", "(text,unknown)", "(unknown,integer)"):
        query(
            f"PREPARE basic_inferred_pair{signature} AS "
            "SELECT id FROM business.items WHERE id=$2 AND label=$1"
        )
        try:
            assert query("SELECT parameter_types::TEXT FROM pg_catalog.pg_prepared_statements "
                         "WHERE name='basic_inferred_pair'") == [["{text,integer}"]]
            for arguments, expected in (
                ("'你好',1", [["1"]]),
                ("'不存在',1", []),
                ("NULL,1", []),
                ("'你好',NULL", []),
                ("'你好',1", [["1"]]),
            ):
                actual = query(f"EXECUTE basic_inferred_pair({arguments})")
                assert actual == expected, (arguments, actual, expected)
        finally:
            query("DEALLOCATE basic_inferred_pair")

    query("PREPARE basic_repeated_parameter(bigint) AS "
          "SELECT $1 AS bound, user_id FROM orders WHERE user_id=$1")
    try:
        assert query("EXECUTE basic_repeated_parameter(1)") == [["1", "1"]]
        assert query("EXECUTE basic_repeated_parameter(2)") == [["2", "2"]]
        assert query("EXECUTE basic_repeated_parameter(NULL)") == []
        failed("EXECUTE basic_repeated_parameter(1,2)", "42601")
        assert query("EXECUTE basic_repeated_parameter(1)") == [["1", "1"]]
    finally:
        query("DEALLOCATE basic_repeated_parameter")

    failed("PREPARE basic_unused_first AS SELECT $2::BIGINT AS result", "42P18")
    assert query(
        "SELECT name FROM pg_prepared_statements WHERE name='basic_unused_first'"
    ) == []
    query("PREPARE basic_unused_first(text,bigint) AS SELECT $2 AS result")
    try:
        assert query(
            "SELECT parameter_types::text FROM pg_prepared_statements "
            "WHERE name='basic_unused_first'"
        ) == [["{text,bigint}"]]
        assert query("EXECUTE basic_unused_first('unused',7)") == [["7"]]
        assert query("EXECUTE basic_unused_first(NULL,8)") == [["8"]]
        failed("EXECUTE basic_unused_first(7)", "42601")
        assert query("EXECUTE basic_unused_first('unused',NULL)") == [[None]]
    finally:
        query("DEALLOCATE basic_unused_first")

    names = (
        "SELECT name FROM pg_catalog.pg_prepared_statements "
        "WHERE lower(name)='basic_case_lookup'"
    )
    query('PREPARE "Basic_Case_Lookup" AS SELECT amount FROM orders WHERE user_id=1')
    try:
        failed("EXECUTE Basic_Case_Lookup", "26000")
        query("PREPARE Basic_Case_Lookup AS SELECT amount FROM orders WHERE user_id=2")
        try:
            assert sorted(query(names)) == [["Basic_Case_Lookup"], ["basic_case_lookup"]]
            assert query('EXECUTE "Basic_Case_Lookup"') == [["1"]]
            assert query('EXECUTE "basic_case_lookup"') == [["2"]]
            assert query("EXECUTE BASIC_CASE_LOOKUP") == [["2"]]
        finally:
            query("DEALLOCATE BASIC_CASE_LOOKUP")
        assert query(names) == [["Basic_Case_Lookup"]]
        failed("EXECUTE BASIC_CASE_LOOKUP", "26000")
        assert query('EXECUTE "Basic_Case_Lookup"') == [["1"]]
    finally:
        query('DEALLOCATE "Basic_Case_Lookup"')
    assert query(names) == []

    for name, key in (("basic_release_first", 1), ("basic_release_second", 2)):
        query(f"PREPARE {name} AS SELECT amount FROM orders WHERE user_id={key}")
        assert query(f"EXECUTE {name}") == [[str(key)]], name
    # PostgreSQL ExecuteQuery only evaluates arguments for a parameterized plan.
    assert query("EXECUTE basic_release_first(1)") == [["1"]]
    assert query("EXECUTE basic_release_first") == [["1"]]
    release_catalog = (
        "SELECT name, parameter_types::TEXT FROM pg_catalog.pg_prepared_statements "
        "WHERE name IN ('basic_release_first', 'basic_release_second') ORDER BY name"
    )
    assert query(release_catalog) == [["basic_release_first", "{}"], ["basic_release_second", "{}"]]
    query("DEALLOCATE ALL")
    assert query(release_catalog) == []
    failed("EXECUTE basic_release_first", "26000")
    failed("EXECUTE basic_release_second", "26000")
    assert query("DEALLOCATE ALL") == []
    assert query(release_catalog) == []


def check_basic_select(query, root, client):
    cases = [
        ("constant", "SELECT 1 AS n", [["1"]]),
        ("constant_limit_zero", "SELECT 1 AS n LIMIT 0", []),
        ("constant_offset_zero", "SELECT 1 AS n OFFSET 0", [["1"]]),
        ("constant_offset_one", "SELECT 1 AS n OFFSET 1", []),
        ("no_from_count", "SELECT COUNT(*)", [["1"]]),
        ("no_from_count_value", "SELECT COUNT(7)", [["1"]]),
        ("no_from_count_null", "SELECT COUNT(NULL::INTEGER)", [["0"]]),
        ("no_from_count_distinct", "SELECT COUNT(DISTINCT 7)", [["1"]]),
        ("no_from_count_distinct_null", "SELECT COUNT(DISTINCT NULL::INTEGER)", [["0"]]),
        ("no_from_count_filtered", "SELECT COUNT(*) WHERE FALSE", [["0"]]),
        ("no_from_sum", "SELECT SUM(7)", [["7"]]),
        ("no_from_avg", "SELECT AVG(7)", [["7.0000000000000000"]]),
        ("no_from_min", "SELECT MIN(7)", [["7"]]),
        ("no_from_max", "SELECT MAX(7)", [["7"]]),
        ("no_from_avg_empty", "SELECT AVG(7) WHERE FALSE", [[None]]),
        ("no_from_min_empty", "SELECT MIN(7) WHERE FALSE", [[None]]),
        ("no_from_max_empty", "SELECT MAX(7) WHERE FALSE", [[None]]),
        ("no_from_count_filter_true", "SELECT COUNT(*) FILTER (WHERE TRUE)", [["1"]]),
        ("no_from_count_filter_false", "SELECT COUNT(*) FILTER (WHERE FALSE)", [["0"]]),
        ("no_from_count_filter_null", "SELECT COUNT(*) FILTER (WHERE NULL::BOOLEAN)", [["0"]]),
        *(
            (f"no_from_{function.lower()}_{label}", f"SELECT {function}({expression}){suffix}", [[expected]])
            for function in ("BOOL_AND", "BOOL_OR", "EVERY")
            for label, expression, suffix, expected in (
                ("true", "TRUE", "", "t"),
                ("false", "FALSE", "", "f"),
                ("null", "NULL::BOOLEAN", "", None),
                ("empty", "TRUE", " WHERE FALSE", None),
            )
        ),
        *(
            (f"no_from_{expression.split('(')[0].lower()}_{label}",
             f"SELECT {expression}{suffix}", [[expected]])
            for expression, one_row, zero_rows in (
                ("STDDEV_SAMP(2::DOUBLE PRECISION)", None, None),
                ("STDDEV_POP(2::DOUBLE PRECISION)", "0", None),
                ("VAR_SAMP(2::DOUBLE PRECISION)", None, None),
                ("VAR_POP(2::DOUBLE PRECISION)", "0", None),
                ("STDDEV(2::DOUBLE PRECISION)", None, None),
                ("VARIANCE(2::DOUBLE PRECISION)", None, None),
                ("COVAR_SAMP(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", None, None),
                ("COVAR_POP(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "0", None),
                ("CORR(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", None, None),
                ("REGR_AVGX(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "5", None),
                ("REGR_AVGY(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "2", None),
                ("REGR_COUNT(2::DOUBLE PRECISION,5::DOUBLE PRECISION)", "1", "0"),
            )
            for label, suffix, expected in (("single", "", one_row), ("empty", " WHERE FALSE", zero_rows))
        ),
        ("no_from_empty_group_set", "SELECT COUNT(*),SUM(7) GROUP BY ()", [["1", "7"]]),
        ("no_from_empty_group_set_filtered", "SELECT COUNT(*),SUM(7) WHERE FALSE GROUP BY ()", [["0", None]]),
        ("no_from_grouping_sets_all", "SELECT COUNT(*) GROUP BY ALL GROUPING SETS ((),())", [["1"], ["1"]]),
        ("no_from_grouping_sets_distinct", "SELECT COUNT(*) GROUP BY DISTINCT GROUPING SETS ((),())", [["1"]]),
        ("no_from_grouping_sets_all_filtered",
         "SELECT COUNT(*) WHERE FALSE GROUP BY ALL GROUPING SETS ((),())", [["0"], ["0"]]),
        ("no_from_grouping_sets_distinct_filtered",
         "SELECT COUNT(*) WHERE FALSE GROUP BY DISTINCT GROUPING SETS ((),())", [["0"]]),
        ("no_from_having_true", "SELECT COUNT(*) HAVING COUNT(*)=1", [["1"]]),
        ("no_from_having_false", "SELECT COUNT(*) HAVING COUNT(*)=0", []),
        ("no_from_having_null", "SELECT SUM(7) WHERE FALSE HAVING SUM(7)>0", []),
        ("no_from_sum_filtered", "SELECT SUM(7) WHERE FALSE", [[None]]),
        ("constant_fetch_first", "SELECT 1 AS n FETCH FIRST ROW ONLY", [["1"]]),
        ("constant_where_true", "SELECT 1 AS n WHERE TRUE", [["1"]]),
        ("constant_where_false", "SELECT 1 AS n WHERE FALSE", []),
        ("constant_where_null", "SELECT 1 AS n WHERE NULL::BOOLEAN", []),
        ("constant_all", "SELECT ALL 1 AS n", [["1"]]),
        ("constant_all_empty", "SELECT ALL 1 AS n WHERE FALSE", []),
        ("constant_distinct", "SELECT DISTINCT 1 AS n", [["1"]]),
        ("constant_distinct_null", "SELECT DISTINCT NULL::INTEGER AS n", [[None]]),
        ("constant_distinct_empty", "SELECT DISTINCT 1 AS n WHERE FALSE", []),
        ("constant_distinct_on", "SELECT DISTINCT ON (n) 1 AS n ORDER BY n", [["1"]]),
        ("constant_distinct_on_null", "SELECT DISTINCT ON (n) NULL::INTEGER AS n ORDER BY n", [[None]]),
        ("constant_distinct_on_empty", "SELECT DISTINCT ON (n) 1 AS n WHERE FALSE ORDER BY n", []),
        ("typed_null", "SELECT CAST(NULL AS INTEGER) AS n", [[None]]),
        *(
            (f"constant_{operation.lower().replace(' ', '_')}_{right}",
             f"SELECT 1 AS n {operation} SELECT {right} ORDER BY n", [[value] for value in expected])
            for operation, equal, different in (
                ("UNION", ("1",), ("1", "2")),
                ("UNION DISTINCT", ("1",), ("1", "2")),
                ("UNION ALL", ("1", "1"), ("1", "2")),
                ("INTERSECT", ("1",), ()),
                ("INTERSECT DISTINCT", ("1",), ()),
                ("INTERSECT ALL", ("1",), ()),
                ("EXCEPT", (), ("1",)),
                ("EXCEPT DISTINCT", (), ("1",)),
                ("EXCEPT ALL", (), ("1",)),
            )
            for right, expected in ((1, equal), (2, different))
        ),
        ("constant_scalar_subquery", "SELECT (SELECT 7)", [["7"]]),
        ("constant_scalar_subquery_null", "SELECT (SELECT NULL::INTEGER)", [[None]]),
        ("constant_scalar_subquery_empty", "SELECT (SELECT 7 WHERE FALSE)", [[None]]),
        ("constant_exists", "SELECT EXISTS (SELECT NULL::INTEGER)", [["t"]]),
        ("constant_exists_multiple_columns", "SELECT EXISTS (SELECT 1, NULL::TEXT)", [["t"]]),
        ("constant_exists_multiple_columns_empty", "SELECT EXISTS (SELECT 1, NULL::TEXT WHERE FALSE)", [["f"]]),
        ("constant_exists_empty", "SELECT EXISTS (SELECT 1 WHERE FALSE)", [["f"]]),
        ("constant_not_exists", "SELECT NOT EXISTS (SELECT 1)", [["f"]]),
        ("constant_not_exists_empty", "SELECT NOT EXISTS (SELECT 1 WHERE FALSE)", [["t"]]),
        *(
            (f"constant_subquery_{name}_{case}", f"SELECT 1 {operator} ({subquery})", [[expected]])
            for name, operator, matches, misses, empty in (
                ("in", "IN", "t", "f", "f"),
                ("not_in", "NOT IN", "f", "t", "t"),
                ("any", "= ANY", "t", "f", "f"),
                ("some", "= SOME", "t", "f", "f"),
                ("all", "= ALL", "t", "f", "t"),
            )
            for case, subquery, expected in (
                ("match", "SELECT 1", matches),
                ("miss", "SELECT 2", misses),
                ("null", "SELECT NULL::INTEGER", None),
                ("empty", "SELECT 1 WHERE FALSE", empty),
            )
        ),
        *(
            (f"constant_cte_{name}_{case}", f"WITH c(n) AS {modifier}({body}) SELECT n FROM c", expected)
            for name, modifier in (
                ("default", ""), ("materialized", "MATERIALIZED "), ("not_materialized", "NOT MATERIALIZED "),
            )
            for case, body, expected in (
                ("one", "SELECT 7", [["7"]]),
                ("null", "SELECT NULL::INTEGER", [[None]]),
                ("empty", "SELECT 7 WHERE FALSE", []),
            )
        ),
        *(
            (f"constant_derived_{name}_{case}", f"SELECT {projection} FROM ({body}){alias}", expected)
            for name, projection, alias in (
                ("anonymous", "n", ""),
                ("table_alias", "v.n", " AS v"),
                ("column_alias", "v.value", " AS v(value)"),
            )
            for case, body, expected in (
                ("one", "SELECT 7 AS n", [["7"]]),
                ("null", "SELECT NULL::INTEGER AS n", [[None]]),
                ("empty", "SELECT 7 AS n WHERE FALSE", []),
            )
        ),
        *(
            (f"constant_null_left_{name}_{case}", f"SELECT NULL::INTEGER {operator} ({subquery})", [[expected]])
            for name, operator, empty in (
                ("in", "IN", "f"), ("not_in", "NOT IN", "t"),
                ("any", "= ANY", "f"), ("some", "= SOME", "f"), ("all", "= ALL", "t"),
            )
            for case, subquery, expected in (
                ("one", "SELECT 1", None),
                ("null", "SELECT NULL::INTEGER", None),
                ("empty", "SELECT 1 WHERE FALSE", empty),
            )
        ),
        *(
            (
                f"subquery_mixed_null_{name}_{left}",
                f"SELECT {left} {operator} (SELECT v FROM (VALUES (1),(NULL::INTEGER)) AS rhs(v))",
                [[expected]],
            )
            for name, operator, match, miss in (
                ("in", "IN", "t", None), ("not_in", "NOT IN", "f", None),
                ("any", "= ANY", "t", None), ("some", "= SOME", "t", None),
                ("all", "= ALL", None, "f"),
            )
            for left, expected in ((1, match), (2, miss))
        ),
        *(
            (
                f"constant_quantified_{name}_{quantifier.lower()}_{right}",
                f"SELECT 1 {operator} {quantifier} (SELECT {right})",
                [[expected]],
            )
            for name, operator, smaller, equal, larger in (
                ("not_equal", "<>", "t", "f", "t"),
                ("less", "<", "f", "f", "t"),
                ("less_or_equal", "<=", "f", "t", "t"),
                ("greater", ">", "t", "f", "f"),
                ("greater_or_equal", ">=", "t", "t", "f"),
            )
            for quantifier in ("ANY", "SOME", "ALL")
            for right, expected in ((0, smaller), (1, equal), (2, larger))
        ),
        ("values", "VALUES (1)", [["1"]]),
        ("projection", "SELECT user_id AS id FROM orders WHERE user_id=1", [["1"]]),
        ("empty_result", "SELECT user_id FROM orders WHERE user_id<0", []),
        ("addition", "SELECT user_id+2 FROM orders WHERE user_id=1", [["3"]]),
        ("subtraction", "SELECT user_id-2 FROM orders WHERE user_id=1", [["-1"]]),
        ("multiplication", "SELECT user_id*2 FROM orders WHERE user_id=1", [["2"]]),
        ("division", "SELECT user_id/2 FROM orders WHERE user_id=1", [["0.5"]]),
        ("equal", "SELECT user_id=1 FROM orders WHERE user_id=1", [["t"]]),
        ("not_equal_bang_true", "SELECT user_id!=2 FROM orders WHERE user_id=1", [["t"]]),
        ("not_equal_bang_false", "SELECT user_id!=1 FROM orders WHERE user_id=1", [["f"]]),
        ("not_equal_bang_null", "SELECT amount!=1 FROM orders WHERE user_id=0", [[None]]),
        ("isnull_alias_true", "SELECT amount ISNULL FROM orders WHERE user_id=0", [["t"]]),
        ("isnull_alias_false", "SELECT amount ISNULL FROM orders WHERE user_id=1", [["f"]]),
        ("notnull_alias_true", "SELECT amount NOTNULL FROM orders WHERE user_id=1", [["t"]]),
        ("notnull_alias_false", "SELECT amount NOTNULL FROM orders WHERE user_id=0", [["f"]]),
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
    # Source-free built-in aggregates without VALUES execute in PostgreSQL.
    aggregate_oids = {
        "COUNT": 20, "SUM": 20, "AVG": 1700, "MIN": 23, "MAX": 23,
        "BOOL_AND": 16, "BOOL_OR": 16, "EVERY": 16,
        "STDDEV_SAMP": 701, "STDDEV_POP": 701, "VAR_SAMP": 701, "VAR_POP": 701,
        "STDDEV": 701, "VARIANCE": 701, "COVAR_SAMP": 701, "COVAR_POP": 701,
        "CORR": 701, "REGR_AVGX": 701, "REGR_AVGY": 701, "REGR_COUNT": 20,
    }
    for name, sql, expected in cases:
        aggregate = sql.removeprefix("SELECT ").partition("(")[0] if name.startswith("no_from_") else ""
        if name.startswith("no_from_empty_group_set"):
            expected_oids = (20, 20)
        elif aggregate in aggregate_oids:
            expected_oids = (aggregate_oids[aggregate],)
        else:
            expected_oids = ()
        if not expected_oids:
            actual = query(sql)
        else:
            tags = []
            actual, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and tags == [f"SELECT {len(expected)}"], (sql, errors, tags)
            assert description and struct.unpack_from("!H", description)[0] == len(expected_oids), (sql, description)
            offset = 2
            for oid in expected_oids:
                field = description.index(b"\0", offset) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)
                offset = field + 18
        assert actual == expected, (name, sql, actual, expected)
    evidence = [{"case": name, "sql": sql, "rows": expected} for name, sql, expected in cases]
    (root / "basic-select-acceptance.json").write_text(json.dumps(evidence, indent=2) + "\n")


def run_values(*, client, db, failed, literal, native_baseline, native_oracle, pin, query, root, typed, subcase=None):
    def basic_select():
        check_basic_select(query, root, client)

    def boolean_logic():
        check_basic_boolean_logic(query)

    def typed_arithmetic():
        check_basic_typed_arithmetic(query, client)

    def arithmetic_errors():
        check_basic_arithmetic_errors(client, query)

    def typed_comparisons():
        check_basic_typed_comparisons(query)

    def exact_numeric_comparisons():
        check_exact_numeric_comparisons(query)

    def float_special_values():
        check_float_special_values(query)

    def typed_null_expressions():
        check_typed_null_expressions(query, client)

    def conditionals():
        check_basic_conditionals(query)

    def array_membership_rejections():
        check_array_membership_rejections(client, query)

    def typed_membership():
        check_typed_membership(query)

    def typed_extrema():
        check_typed_extrema(query, client)

    def text_functions():
        check_basic_text_functions(query, failed)

    def chr_unicode_bounds():
        for codepoint in (-1, 0xD800, 0xDFFF, 0x110000):
            sql = f"SELECT CHR((id+({codepoint - 1}))::INTEGER) FROM business.items WHERE id=1"
            tags = []
            rows, errors, _, _ = client.query(sql, command_tags=tags)
            assert not rows and errors and not tags, (sql, rows, errors, tags)
            assert "invalid utf8 codepoint" in errors[0]["M"].casefold(), (sql, errors)
        assert query("SELECT CHR((id+64)::INTEGER) FROM business.items WHERE id=1") == [["A"]]

    def substring_unsupported_forms():
        for expression in (
            "pg_catalog.substr(label,1,1)",
            "pg_catalog.substring(label,'你'::TEXT)",
            "SUBSTRING(label,'你')",
            "SUBSTRING(label FROM '你')",
            "SUBSTRING(label SIMILAR '你%' ESCAPE '#')",
            r"SUBSTRING((CASE WHEN id=1 THEN BYTEA '\x00ff' END) FROM 1)",
            r"SUBSTRING((CASE WHEN id=1 THEN BYTEA '\x00ff' END) FROM 1 FOR 1)",
        ):
            sql = f"SELECT {expression} FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query("SELECT SUBSTRING(label FROM 1 FOR 1) FROM business.items WHERE id=1") == [["你"]]

    def character_length_admission():
        for function in ("CHARACTER_LENGTH", "pg_catalog.CHARACTER_LENGTH"):
            sql = f"SELECT {function}(label) FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query("SELECT CHAR_LENGTH(label) FROM business.items WHERE id=1") == [["2"]]
        assert query("SELECT CHARACTER_LENGTH('你好😀'::TEXT)") == [["3"]]

    def substring_negative_length():
        for expression in (
            "SUBSTRING('你😀'::TEXT, 1, -1)",
            "SUBSTRING('你😀'::TEXT FROM 1 FOR -1)",
            "SUBSTRING('你😀'::TEXT FOR -1)",
        ):
            sql = f"SELECT {expression}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["22011"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query("SELECT SUBSTRING('你😀'::TEXT FOR 2)") == [["你😀"]]

    def position_binding():
        for expression in (
            "POSITION('好' IN label)",
            r"POSITION(BYTEA '\xff' IN (CASE WHEN id=1 THEN BYTEA '\x00ff' END))",
        ):
            sql = f"SELECT {expression} FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query("SELECT STRPOS(label,'好') FROM business.items WHERE id=1") == [["2"]]

    def concat_arities():
        check_basic_concat_arities(query, failed)

    def concat_scalar_types():
        check_basic_concat_scalar_types(native_oracle)

    def numeric_functions():
        check_basic_numeric_functions(native_oracle)

    def numeric_overloads():
        check_basic_numeric_overloads(query)

    def unary_numeric_types():
        check_basic_unary_numeric_types(query)

    def ieee_math_domains():
        check_ieee_math_domains(query)

    def binary_numeric_types():
        check_basic_binary_numeric_types(query, client)

    def rounding():
        check_basic_rounding(query, client)

    def basic_aggregates():
        check_basic_aggregates(native_oracle, query)

    def unsupported_regression_operations():
        for function in ("REGR_SLOPE", "REGR_INTERCEPT", "REGR_R2", "REGR_SXX", "REGR_SYY", "REGR_SXY"):
            for window in ("", " OVER ()"):
                sql = f"SELECT {function}(amount::double precision,user_id::double precision){window} FROM orders"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
                assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query("SELECT COUNT(*) FROM orders WHERE user_id<3") == [["3"]]

    def aggregate_modifiers():
        check_basic_aggregate_modifiers(query)

    def ordered_aggregate_rejection():
        for expression in (
            "COUNT(user_id ORDER BY user_id)",
            "SUM(user_id ORDER BY user_id)",
            "MIN(user_id ORDER BY user_id)",
            "AVG(user_id ORDER BY user_id DESC)",
            "MAX(user_id ORDER BY user_id DESC NULLS LAST)",
        ):
            sql = f"SELECT {expression} FROM orders WHERE user_id<3"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query("SELECT SUM(user_id) FROM orders WHERE user_id<3") == [["3"]]

    def statistical_modifiers():
        check_statistical_aggregate_modifiers(native_oracle)

    def variance_numeric_input_types():
        for function, expected in (
            ("STDDEV_SAMP", "1"), ("STDDEV", "1"), ("VAR_SAMP", "1"), ("VARIANCE", "1"),
            ("STDDEV_POP", "0.816496580927726"), ("VAR_POP", "0.666666666666667"),
        ):
            for input_type in ("SMALLINT", "INTEGER", "BIGINT", "NUMERIC(6,2)", "REAL", "DOUBLE PRECISION"):
                source = f"(VALUES (1::{input_type}),(2::{input_type}),(3::{input_type}),(NULL::{input_type})) AS v(x)"
                sql = f"SELECT {function}(x) FROM {source}"
                rows, errors, description, _ = client.query(sql)
                assert not errors and len(rows) == 1 and len(rows[0]) == 1 and rows[0][0] is not None, (sql, rows, errors)
                assert abs(Decimal(rows[0][0]) - Decimal(expected)) < Decimal("1e-12"), (sql, rows, expected)
                field_end = description.index(b'\0', 2)
                assert struct.unpack_from("!I", description, field_end + 7)[0] == 701, (sql, description)

    def small_sample_sizes():
        check_basic_statistical_sample_sizes(query, client)

    def paired_aggregate_types():
        pair_functions = (
            ("COVAR_SAMP", 701), ("COVAR_POP", 701), ("CORR", 701),
            ("REGR_AVGX", 701), ("REGR_AVGY", 701), ("REGR_COUNT", 20),
        )
        for pair_source, expected_values in (
            ("(VALUES (2::REAL,5::INTEGER),(4,9),(NULL,7),(3,NULL)) AS v(y,x)", ("4", "2", "1", "7", "3", "2")),
            ("(VALUES (0.5::NUMERIC(4,1),5::BIGINT),(1.5,9),(NULL,7),(3.5,NULL)) AS v(y,x)",
             ("2", "1", "1", "7", "1", "2")),
        ):
            for (function, oid), expected in zip(pair_functions, expected_values, strict=True):
                sql = f"SELECT {function}(y,x) FROM {pair_source}"
                rows, errors, description, _ = client.query(sql)
                assert not errors and len(rows) == 1 and len(rows[0]) == 1 and rows[0][0] is not None, (sql, rows, errors)
                assert Decimal(rows[0][0]) == Decimal(expected), (sql, rows, expected)
                field_end = description.index(b'\0', 2)
                assert struct.unpack_from("!I", description, field_end + 7)[0] == oid, (sql, description)

    def check_wide_result(sql, expected):
        rows, errors, description, _ = client.query(sql)
        assert not errors and rows == expected, (sql, rows, errors)
        assert description and struct.unpack_from("!H", description)[0] == 1, description
        end = description.index(b"\0", 2)
        assert struct.unpack_from("!I", description, end + 7)[0] == 1700, description
        assert struct.unpack_from("!i", description, end + 13)[0] == (38 << 16) + 4, description

    def window_over_wide_sum():
        check_wide_result("SELECT first_value(total) OVER () FROM "
                          "(SELECT sum(user_id::bigint) AS total FROM orders WHERE user_id IN (1,2)) AS s",
                          [["3"]])

    def wide_sum_absolute_value():
        # Each product fits BIGINT. The sum needs DuckDB's wider accumulator.
        factor = 4611686018427387903
        check_wide_result(f"SELECT CAST(ABS(SUM(-user_id * {factor}::bigint)) AS numeric(38,0)) AS total "
                          "FROM orders WHERE user_id IN (1,2)", [[str(3 * factor)]])

    def nested_sum_arithmetic():
        check_wide_result("SELECT ABS(SUM(user_id::integer)) + 9223372036854775807::bigint "
                          "FROM orders WHERE user_id IN (1,2)", [["9223372036854775810"]])

    def window_sum_case_arithmetic():
        check_wide_result("SELECT CASE WHEN user_id=1 THEN SUM(user_id::integer) OVER () + 1 "
                          "ELSE 0 END FROM orders WHERE user_id IN (1,2) ORDER BY user_id",
                          [["4"], ["0"]])

    def integer_sum_output_boundary():
        # The direct, sorted and DISTINCT shapes share one result declaration.
        # BIGINT uses the PG SUM overload returning an unconstrained NUMERIC.
        source = "FROM orders WHERE user_id IN (1,2)"
        for modifier, order in (("", ""), ("", " ORDER BY total"), ("DISTINCT ", "")):
            check_wide_result(f"SELECT {modifier}SUM(user_id::bigint) AS total {source}{order}", [["3"]])
        check_wide_result(f"SELECT SUM(user_id::bigint) OVER () {source} ORDER BY user_id",
                          [["3"], ["3"]])
        check_wide_result("SELECT SUM(user_id::bigint) FROM orders WHERE user_id IN (1,2) AND user_id < 0",
                          [[None]])

    def wide_sum_intermediate():
        # 108 * 10^36 fits HUGEINT but exceeds the PG NUMERIC(38,0) result domain.
        inner = ("SELECT SUM(user_id::integer) * 6000000000000000000::bigint "
                 "* 6000000000000000000::bigint AS x FROM orders WHERE user_id IN (1,2)")
        check_wide_result(f"SELECT x - x FROM ({inner}) s", [["0"]])
        rows, errors, _, _ = client.query(f"SELECT x FROM ({inner}) s")
        assert not rows and errors and f"Could not cast value {108 * 10**36} to DECIMAL(38,0)" in errors[0]["M"], errors
        assert query("SELECT 1") == [["1"]]

    def derived_sum_case():
        check_wide_result("SELECT CASE WHEN n > 0 THEN t ELSE u END FROM "
                          "(SELECT COUNT(*) AS n, SUM(user_id::integer) AS t, "
                          "SUM(-user_id::integer) AS u FROM orders WHERE user_id IN (1,2)) s",
                          [["3"]])

    def mixed_sum_set_rejection():
        sql = ("SELECT SUM(user_id::integer) FROM orders WHERE user_id=1 "
               "UNION ALL SELECT user_id::bigint FROM orders WHERE user_id=2")
        rows, errors, _, _ = client.query(sql)
        assert not rows and [error["C"] for error in errors] == ["0A000"], (sql, rows, errors)
        assert "native set result needs an explicit public CAST" in errors[0]["M"], errors
        assert query("SELECT 1") == [["1"]]

    def correlated_join_sum_slot():
        check_wide_result("SELECT (SELECT j.t) FROM "
                          "((SELECT SUM(user_id::integer) AS t FROM orders WHERE user_id IN (1,2)) s "
                          "CROSS JOIN (VALUES (1)) v(k)) j", [["3"]])

    def correlated_outer_sum_slot():
        check_wide_result("SELECT (SELECT s.t) FROM "
                          "(SELECT SUM(user_id::integer) AS t FROM orders WHERE user_id IN (1,2)) s",
                          [["3"]])

    def scalar_subquery_sum_slot():
        check_wide_result("SELECT (SELECT SUM(i.user_id::integer) FROM orders i WHERE i.user_id=o.user_id) "
                          "FROM orders o WHERE o.user_id IN (1,2) ORDER BY o.user_id", [["1"], ["2"]])

    def derived_sum_slots():
        check_wide_result("SELECT ABS(t) FROM (SELECT n, t FROM "
                          "(SELECT COUNT(*) AS n, SUM(user_id::integer) AS t FROM orders "
                          "WHERE user_id IN (1,2)) s) q", [["3"]])

    def set_sum_slots():
        check_wide_result("SELECT SUM(user_id::integer) AS t FROM orders WHERE user_id=1 "
                          "UNION ALL SELECT SUM(user_id::integer) FROM orders WHERE user_id=2 ORDER BY t",
                          [["1"], ["2"]])

    def typed_aggregates():
        check_basic_typed_aggregates(client)

    def non_numeric_aggregates():
        check_basic_non_numeric_aggregates(query, client)

    def temporal_extract():
        check_basic_temporal_extract(query, failed)

    def extract_null_rows_and_result_types():
        for field, source, expected, oid in (
            ("YEAR", "day", "2026", 20),
            ("SECOND", "TIME '01:02:03.125'", "3", 20),
            ("MICROSECONDS", "TIME '01:02:03.125'", "3125000", 20),
            ("SECOND", "TIMESTAMP '1969-12-31 23:59:59.999999'", "59", 20),
            ("MICROSECONDS", "TIMESTAMP '1969-12-31 23:59:59.999999'", "59999999", 20),
            ("EPOCH", "TIME '00:00:00.125'", "0.125", 701),
            ("EPOCH", "TIMESTAMP '1970-01-01 00:00:00.125'", "0.125", 701),
            ("EPOCH", "TIME '23:59:59.999999'", "86399.999999", 701),
            ("EPOCH", "TIMESTAMP '1969-12-31 23:59:59.999999'", "-0.000001", 701),
        ):
            argument = f"CASE WHEN label IS NOT NULL THEN {source} END"
            for expression in (
                f"EXTRACT({field} FROM {argument})",
                f"pg_catalog.extract('{field.lower()}', {argument})",
            ):
                sql = f"SELECT {expression} AS result FROM business.items WHERE id<2 ORDER BY id"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and len(rows) == 2 and rows[0] == [None], (sql, rows, errors)
                assert len(rows[1]) == 1 and Decimal(rows[1][0]) == Decimal(expected), (sql, rows, expected)
                assert tags == ["SELECT 2"], (sql, tags)
                field_end = description.index(b"\0", 2)
                assert struct.unpack_from("!I", description, field_end + 7)[0] == oid, (sql, description)


    def prepared_statement_lifecycle():
        check_basic_prepared_statement(query, failed)

    def text_and_rounding_columns():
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

    def distinct_and_union_queries():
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

    def round_requires_constant_scale():
        round_error=native_baseline('SELECT ROUND(price,CAST(id AS INTEGER)) FROM business.money')
        assert round_error['sqlstate']=='XX000' and round_error['message']=='must be a constant expression',round_error

    def distinct_on():
        assert query('SELECT DISTINCT ON (user_id) user_id,amount FROM orders ORDER BY user_id,amount LIMIT 3')==[['0',None],['1','1'],['2','2']]

    def float_rounding_ties():
        assert query('SELECT ROUND(CAST(2.5 AS DOUBLE PRECISION)) AS constant,ROUND(value) AS value FROM business.floating ORDER BY value NULLS FIRST')==[['2',None],['2','-2'],['2','2']]

    def distinct_distributed_aggregates():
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

    def filtered_and_distinct_aggregates():
        for sql in ['SELECT SUM(DISTINCT amount) FROM orders','SELECT STDDEV_SAMP(DISTINCT amount) FROM orders','SELECT COUNT(DISTINCT amount) FILTER (WHERE user_id<2) FROM orders']:
            expected=db.execute(sql).fetchall();actual=query(sql)
            assert len(actual)==len(expected) and all(all((v is None and reference is None) or (v is not None and reference is not None and math.isclose(float(v),float(reference),rel_tol=1e-9,abs_tol=1e-12)) for v,reference in zip(row,wanted)) for row,wanted in zip(actual,expected)),(sql,actual,expected)

    def distinct_tuple_rejection():
        for sql in ['SELECT COUNT(DISTINCT (user_id,amount)) FROM orders']:
            _,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='0A000',(sql,errors)

    def statistical_nan_and_infinity():
        for literal_value in ['NaN','Infinity']:
            sql="SELECT STDDEV_SAMP(CASE WHEN id=1 THEN CAST('"+literal_value+"' AS DOUBLE PRECISION) ELSE price END) FROM business.money"
            rows,errors,_,_=client.query(sql)
            assert not errors and len(rows)==1 and math.isnan(float(rows[0][0])),(sql,rows,errors)

    def aggregate_and_join_boundaries():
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

    def prepared_distinct_aggregate():
        query('PREPARE complete_agg(bigint) AS SELECT COUNT(DISTINCT amount),STDDEV_SAMP(amount) FROM orders WHERE user_id<$1')
        assert query('EXECUTE complete_agg(2)')==[['1',None]]
        assert query('EXECUTE complete_agg(0)')==[['0',None]]
        query('DEALLOCATE complete_agg')

    def prepared_rounding_scale():
        query('PREPARE scalar_round(integer) AS SELECT id,ROUND(price/1,$1) AS x FROM business.money ORDER BY id')
        actual=query('EXECUTE scalar_round(0)')
        expected=[['1','12'],['2','0'],['3',None]]
        assert len(actual)==3 and all(a[0]==b[0] and equal_cell(a[1],b[1],True) for a,b in zip(actual,expected)),actual
        assert query('EXECUTE scalar_round(NULL)')==[['1',None],['2',None],['3',None]]
        query('DEALLOCATE scalar_round')

    def prepared_union_with_limit():
        query('PREPARE union_bound(bigint) AS SELECT user_id AS x FROM orders WHERE user_id<$1 UNION ALL SELECT user_id FROM orders WHERE user_id<$1 ORDER BY x LIMIT 5')
        assert query('EXECUTE union_bound(2)')==[['0'],['0'],['1'],['1']]
        assert query('EXECUTE union_bound(1)')==[['0'],['0']]
        query('DEALLOCATE union_bound')

    def intersection_and_difference():
        for sql in ['SELECT user_id FROM orders INTERSECT SELECT user_id FROM orders','SELECT user_id FROM orders EXCEPT SELECT user_id FROM orders']:
            expected=[[str(v) for v in row] for row in db.execute(sql).fetchall()]
            assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected)),sql

    def full_row_number_domain():
        assert Counter(map(tuple,query('SELECT * FROM (SELECT row_number() OVER () AS n FROM orders) s')))==Counter((str(i),) for i in range(1,1001))

    def union_incompatible_cast():
        union_error=native_baseline('SELECT fraction AS x FROM business.money UNION ALL SELECT id FROM business.money')
        assert union_error['sqlstate']=='XX000' and union_error['message']=='Could not cast value',union_error

    def union_all_multiset():
        sql='SELECT user_id FROM orders UNION ALL SELECT 1'
        assert Counter(map(tuple,query(sql)))==Counter([(str(i),) for i in range(1000)]+[('1',)]),sql

    def pinned_q71():
        q71_path=ROOT/'scripts/tpcds/queries/q71.sql';assert hashlib.sha256(q71_path.read_bytes()).hexdigest()==pin['query_sha256']['q71.sql']
        q71=q71_path.read_text();expected_q71=[[str(v) for v in row] for row in db.execute(q71).fetchall()]
        assert expected_q71==[['51','union_brand','8','15','42.25']],expected_q71
        assert query(q71)==expected_q71
        (root/'q71-acceptance.json').write_text(json.dumps({'sql_sha256':pin['query_sha256']['q71.sql'],'rows':expected_q71,'source_types':'original pinned schemas','workers':2,'partitions':3,'union_queries_owner':'pg_resident_relations'},indent=2)+'\n')

    def shared_and_unsupported_subqueries():
        assert query('WITH s AS (SELECT user_id FROM orders WHERE user_id<3) SELECT a.user_id FROM s a JOIN s b ON a.user_id=b.user_id ORDER BY a.user_id')==[['0'],['1'],['2']]
        assert query('WITH s AS MATERIALIZED (SELECT user_id FROM orders WHERE user_id<3) SELECT a.user_id FROM s a JOIN s b ON a.user_id=b.user_id ORDER BY a.user_id')==[['0'],['1'],['2']]
        lateral = ('SELECT * FROM orders a JOIN LATERAL '
                   '(SELECT user_id FROM orders b WHERE b.user_id=a.user_id LIMIT 1) s ON true')
        expected = Counter(map(tuple, query('SELECT a.*,a.user_id FROM orders a')))
        assert sum(expected.values()) == 1000, expected
        assert Counter(map(tuple, query(lateral))) == expected, lateral
        explain = json.loads(query('EXPLAIN (FORMAT JSON) '+lateral)[0][0])[0]
        assert explain['Planning Path'] == 'native' and explain['Fallback'].startswith('disabled'), explain
        for sql in [
            'WITH RECURSIVE s AS (SELECT user_id FROM orders UNION ALL SELECT user_id FROM s) SELECT * FROM s',
            'SELECT * FROM (SELECT user_id FROM orders WHERE false AND random()>0) s',
        ]:
            _,errors,_,_=client.query(sql)
            assert errors and errors[0]['C']=='0A000',(sql,errors)

    def substring_bounds_and_nulls():
        assert query("SELECT SUBSTRING(label,CAST(NULL AS INTEGER),2) AS missing_start,SUBSTRING(label,1,CAST(NULL AS INTEGER)) AS missing_length FROM business.items WHERE id=1")==[[None,None]]
        assert query("SELECT SUBSTRING(label,1,-1) FROM business.items WHERE id=0")==[[None]]
        native_oracle("SELECT SUBSTRING(label,0,2) AS zero_start,SUBSTRING(label,-1,3) AS negative_start,SUBSTRING(label,-1) AS suffix FROM business.items WHERE id=1")
        native_oracle("SELECT SUBSTRING(label,1,-1) FROM business.items WHERE id=1")
        for arguments in (", 2, -1", "FROM 2 FOR -1", "FOR -1"):
            native_oracle(f"SELECT SUBSTRING(label || '😀' {arguments}) AS result FROM business.items WHERE id=1")

    def prepared_membership():
        query("PREPARE scalar_membership(bigint,text) AS SELECT user_id,user_id IN (1,$1,NULL) AS member,CONCAT($2,NULL) AS joined FROM orders WHERE user_id<3 ORDER BY user_id")
        assert query("EXECUTE scalar_membership(2,'x')")==[['0',None,'x'],['1','t','x'],['2','t','x']]
        assert query("EXECUTE scalar_membership(NULL,NULL)")==[['0',None,''],['1','t',''],['2',None,'']]
        query('DEALLOCATE scalar_membership')

    def negative_limit_and_offset():
        slice_sql = "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id"
        for clause, sqlstate in (
            ("LIMIT -1", "2201W"),
            ("FETCH FIRST (-1) ROWS ONLY", "2201W"),
            ("OFFSET -1", "2201X"),
        ):
            sql = f"{slice_sql} {clause}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [sqlstate], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query(slice_sql) == [["0"], ["1"], ["2"]]

    def prepared_operator_limit():
        query('PREPARE operator_limit(bigint) AS SELECT user_id FROM orders WHERE user_id>995 ORDER BY user_id DESC LIMIT $1 OFFSET 1')
        assert query('EXECUTE operator_limit(2)')==[['998'],['997']]
        assert query('EXECUTE operator_limit(0)')==[]
        assert query('EXECUTE operator_limit(NULL)')==[['998'],['997'],['996']]
        failed('EXECUTE operator_limit(-1)','2201W')
        query('DEALLOCATE operator_limit')

    def prepared_page_bounds():
        query("PREPARE basic_page(bigint,bigint) AS "
              "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id LIMIT $1 OFFSET $2")
        try:
            for arguments, expected in (
                ("2,1", [["1"], ["2"]]),
                ("2,NULL", [["0"], ["1"]]),
                ("NULL,1", [["1"], ["2"]]),
                ("NULL,NULL", [["0"], ["1"], ["2"]]),
                ("1,0", [["0"]]),
                ("1,3", []),
                ("0,1", []),
            ):
                sql = f"EXECUTE basic_page({arguments})"
                actual = query(sql)
                assert actual == expected, (sql, actual, expected)
            failed("EXECUTE basic_page(1,-1)", "2201X")
            assert query("EXECUTE basic_page(1,0)") == [["0"]]
        finally:
            query("DEALLOCATE basic_page")

    def fetch_with_ties():
        for ending, boundary in (("ONLY", [["2"]]), ("WITH TIES", [["2"], ["2"]])):
            query(
                "PREPARE basic_fetch(bigint,bigint) AS "
                "SELECT x FROM (VALUES (1),(2),(2),(3)) v(x) ORDER BY x "
                f"OFFSET $1 ROWS FETCH NEXT ($2) ROWS {ending}"
            )
            try:
                for arguments, expected in (
                    ("1,1", boundary),
                    ("1,0", []),
                    ("1,NULL", [["2"], ["2"], ["3"]]),
                    ("NULL,1", [["1"]]),
                    ("4,1", []),
                ):
                    sql = f"EXECUTE basic_fetch({arguments})"
                    assert query(sql) == expected, (sql, expected)
                failed("EXECUTE basic_fetch(0,-1)", "2201W")
                failed("EXECUTE basic_fetch(-1,1)", "2201X")
                assert query("EXECUTE basic_fetch(1,1)") == boundary
            finally:
                query("DEALLOCATE basic_fetch")

    def prepared_derived_limit():
        query('PREPARE derived_limit(bigint,bigint) AS WITH s AS (SELECT user_id,amount/3 AS x FROM orders WHERE user_id<$1 ORDER BY user_id DESC LIMIT $2 OFFSET 1) SELECT user_id,x FROM s ORDER BY user_id')
        assert query('EXECUTE derived_limit(4,2)')==[['1',str(1/3)],['2',str(2/3)]]
        assert query('EXECUTE derived_limit(4,0)')==[]
        assert query('EXECUTE derived_limit(NULL,2)')==[]
        query('DEALLOCATE derived_limit')

    def alternate_pg_plan_shapes():
        query('SET enable_hashagg=off; SET enable_hashjoin=off; SET enable_nestloop=off')
        for sql in [
            'SELECT s.user_id,s.n FROM (SELECT user_id,COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY user_id LIMIT 5 OFFSET 2) s ORDER BY user_id DESC',
            'SELECT s.user_id FROM (SELECT a.user_id FROM orders a JOIN orders b ON a.user_id=b.user_id WHERE a.user_id<8 ORDER BY a.user_id LIMIT 3 OFFSET 1) s ORDER BY user_id DESC',
        ]:
            expected=[[str(v) for v in row] for row in db.execute(sql).fetchall()]
            assert query(sql)==expected,sql
        query('RESET enable_hashagg; RESET enable_hashjoin; RESET enable_nestloop')

    checks = {
        'basic_select': basic_select,
        'boolean_logic': boolean_logic,
        'typed_arithmetic': typed_arithmetic,
        'arithmetic_errors': arithmetic_errors,
        'typed_comparisons': typed_comparisons,
        'exact_numeric_comparisons': exact_numeric_comparisons,
        'float_special_values': float_special_values,
        'typed_null_expressions': typed_null_expressions,
        'conditionals': conditionals,
        'array_membership_rejections': array_membership_rejections,
        'typed_membership': typed_membership,
        'typed_extrema': typed_extrema,
        'text_functions': text_functions,
        'chr_unicode_bounds': chr_unicode_bounds,
        'substring_unsupported_forms': substring_unsupported_forms,
        'character_length_admission': character_length_admission,
        'substring_negative_length': substring_negative_length,
        'position_binding': position_binding,
        'concat_arities': concat_arities,
        'concat_scalar_types': concat_scalar_types,
        'numeric_functions': numeric_functions,
        'numeric_overloads': numeric_overloads,
        'unary_numeric_types': unary_numeric_types,
        'ieee_math_domains': ieee_math_domains,
        'binary_numeric_types': binary_numeric_types,
        'rounding': rounding,
        'basic_aggregates': basic_aggregates,
        'unsupported_regression_operations': unsupported_regression_operations,
        'aggregate_modifiers': aggregate_modifiers,
        'ordered_aggregate_rejection': ordered_aggregate_rejection,
        'statistical_modifiers': statistical_modifiers,
        'variance_numeric_input_types': variance_numeric_input_types,
        'small_sample_sizes': small_sample_sizes,
        'paired_aggregate_types': paired_aggregate_types,
        'typed_aggregates': typed_aggregates,
        'wide_sum_absolute_value': wide_sum_absolute_value,
        'window_over_wide_sum': window_over_wide_sum,
        'derived_sum_case': derived_sum_case,
        'integer_sum_output_boundary': integer_sum_output_boundary,
        'wide_sum_intermediate': wide_sum_intermediate,
        'mixed_sum_set_rejection': mixed_sum_set_rejection,
        'scalar_subquery_sum_slot': scalar_subquery_sum_slot,
        'correlated_outer_sum_slot': correlated_outer_sum_slot,
        'correlated_join_sum_slot': correlated_join_sum_slot,
        'nested_sum_arithmetic': nested_sum_arithmetic,
        'window_sum_case_arithmetic': window_sum_case_arithmetic,
        'derived_sum_slots': derived_sum_slots,
        'set_sum_slots': set_sum_slots,
        'non_numeric_aggregates': non_numeric_aggregates,
        'temporal_extract': temporal_extract,
        'extract_null_rows_and_result_types': extract_null_rows_and_result_types,
        'prepared_statement_lifecycle': prepared_statement_lifecycle,
        'text_and_rounding_columns': text_and_rounding_columns,
        'distinct_and_union_queries': distinct_and_union_queries,
        'round_requires_constant_scale': round_requires_constant_scale,
        'distinct_on': distinct_on,
        'float_rounding_ties': float_rounding_ties,
        'distinct_distributed_aggregates': distinct_distributed_aggregates,
        'filtered_and_distinct_aggregates': filtered_and_distinct_aggregates,
        'distinct_tuple_rejection': distinct_tuple_rejection,
        'statistical_nan_and_infinity': statistical_nan_and_infinity,
        'aggregate_and_join_boundaries': aggregate_and_join_boundaries,
        'prepared_distinct_aggregate': prepared_distinct_aggregate,
        'prepared_rounding_scale': prepared_rounding_scale,
        'prepared_union_with_limit': prepared_union_with_limit,
        'intersection_and_difference': intersection_and_difference,
        'full_row_number_domain': full_row_number_domain,
        'union_incompatible_cast': union_incompatible_cast,
        'union_all_multiset': union_all_multiset,
        'pinned_q71': pinned_q71,
        'shared_and_unsupported_subqueries': shared_and_unsupported_subqueries,
        'substring_bounds_and_nulls': substring_bounds_and_nulls,
        'prepared_membership': prepared_membership,
        'negative_limit_and_offset': negative_limit_and_offset,
        'prepared_operator_limit': prepared_operator_limit,
        'prepared_page_bounds': prepared_page_bounds,
        'fetch_with_ties': fetch_with_ties,
        'prepared_derived_limit': prepared_derived_limit,
        'alternate_pg_plan_shapes': alternate_pg_plan_shapes,
    }
    for check in (subcase,) if subcase else checks:
        checks[check]()
