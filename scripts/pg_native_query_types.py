"""Native PG types scenarios, independent of other scenario sessions."""
from datetime import datetime
from decimal import Decimal
import struct
from pg_native_query_checks import check_null_trunc_precision
from test_pg_custom_scan import packet

BOUND_TYPE_CASES = (
    'empty_result_preserves_description', 'invalid_float_precision_0', 'invalid_float_precision_54', 'bound_smallint',
    'bound_integer', 'bound_bigint', 'bound_int2', 'bound_int4',
    'bound_int', 'bound_int8', 'bound_float', 'bound_float_1',
    'bound_float_24', 'bound_float_25', 'bound_float_53', 'bound_float4',
    'bound_float8', 'bound_decimal', 'bound_dec', 'bound_boolean',
    'bound_bool', 'bound_text', 'bound_numeric', 'bound_real',
    'bound_double_precision', 'bound_bytea', 'bound_uuid', 'bound_date',
    'bound_time', 'bound_timestamp', 'bound_timestamptz', 'bound_time_without_time_zone',
    'bound_timestamp_without_time_zone', 'bound_timestamp_with_time_zone',
)


NUMERIC_CONVERSION_CASES = (
    'smallint_to_smallint', 'smallint_to_integer', 'smallint_to_bigint', 'smallint_to_numeric',
    'smallint_to_real', 'smallint_to_double', 'integer_to_smallint', 'integer_to_integer',
    'integer_to_bigint', 'integer_to_numeric', 'integer_to_real', 'integer_to_double',
    'bigint_to_smallint', 'bigint_to_integer', 'bigint_to_bigint', 'bigint_to_numeric',
    'bigint_to_real', 'bigint_to_double', 'numeric_to_smallint', 'numeric_to_integer',
    'numeric_to_bigint', 'numeric_to_numeric', 'numeric_to_real', 'numeric_to_double',
    'real_to_smallint', 'real_to_integer', 'real_to_bigint', 'real_to_numeric',
    'real_to_real', 'real_to_double', 'double_to_smallint', 'double_to_integer',
    'double_to_bigint', 'double_to_numeric', 'double_to_real', 'double_to_double',
    'bigint_above_float_exact_limit_to_numeric', 'bigint_min_to_numeric', 'numeric_above_float_exact_limit_to_bigint', 'numeric_to_bigint_max',
    'bigint_above_float_exact_limit_to_text',
)


CONVERSION_ERROR_CASES = (
    'invalid_integer_text', 'invalid_date_text', 'invalid_date_1900_02_29', 'invalid_date_2024_04_31',
    'invalid_date_2024_13_01', 'smallint_lower_overflow', 'smallint_upper_overflow', 'integer_lower_overflow',
    'integer_upper_overflow', 'bigint_lower_overflow', 'bigint_upper_overflow', 'decimal_rounding_overflow',
)


SCALAR_CONSTANT_CASES = (
    'bigint_scalar_constant', 'unicode_scalar_constant', 'null_bigint_scalar_constant', 'null_text_scalar_constant',
)


TABLE_MAPPING_CASES = (
    'table_relation_2', 'table_relation_0', 'table_cte_2', 'table_cte_0',
)


def check_basic_bound_types(client, query, subcase=None):
    if subcase in (None, 'empty_result_preserves_description'):
        query(
            "PREPARE basic_empty_result(bigint) AS "
            "SELECT user_id AS matched_id FROM business.orders WHERE user_id=$1"
        )
        try:
            expected_description = None
            for argument, expected_rows in (("1", [["1"]]), ("NULL", [])):
                sql = f"EXECUTE basic_empty_result({argument})"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == expected_rows, (sql, errors, rows)
                assert tags == [f"SELECT {len(expected_rows)}"], (sql, tags)
                if expected_description is None:
                    assert description is not None, sql
                    expected_description = description
                else:
                    assert description == expected_description, (sql, description)
        finally:
            query("DEALLOCATE basic_empty_result")

    for precision in (0, 54):
        if subcase not in (None, f'invalid_float_precision_{precision}'):
            continue
        sql = (
            f"PREPARE basic_bound_type(FLOAT({precision})) AS "
            "SELECT $1 FROM business.orders WHERE user_id=1"
        )
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["22023"], (sql, errors)
        assert rows == [] and description is None and tags == [], (sql, rows, description, tags)

    for kind, literal, value, oid in (
        ("SMALLINT", "-32768", "-32768", 21),
        ("INTEGER", "2147483647", "2147483647", 23),
        ("BIGINT", "9007199254740993", "9007199254740993", 20),
        ("INT2", "-32768", "-32768", 21),
        ("INT4", "2147483647", "2147483647", 23),
        ("INT", "2147483647", "2147483647", 23),
        ("INT8", "9007199254740993", "9007199254740993", 20),
        ("FLOAT", "1.25", "1.25", 701),
        ("FLOAT(1)", "1.25", "1.25", 700),
        ("FLOAT(24)", "1.25", "1.25", 700),
        ("FLOAT(25)", "1.25", "1.25", 701),
        ("FLOAT(53)", "1.25", "1.25", 701),
        ("FLOAT4", "1.25", "1.25", 700),
        ("FLOAT8", "-2.5", "-2.5", 701),
        ("DECIMAL", "-12.3400", "-12.3400", 1700),
        ("DEC", "-12.3400", "-12.3400", 1700),
        ("BOOLEAN", "FALSE", "f", 16),
        ("BOOL", "TRUE", "t", 16),
        ("TEXT", "'你好'", "你好", 25),
        ("NUMERIC", "-12.3400", "-12.3400", 1700),
        ("REAL", "1.25", "1.25", 700),
        ("DOUBLE PRECISION", "-2.5", "-2.5", 701),
        ("BYTEA", "'\\x00ff'", "\\x00ff", 17),
        ("UUID", "'00112233-4455-6677-8899-aabbccddeeff'", "00112233-4455-6677-8899-aabbccddeeff", 2950),
        ("DATE", "'2024-02-29'", "2024-02-29", 1082),
        ("TIME", "'23:59:59.123456'", "23:59:59.123456", 1083),
        ("TIMESTAMP", "'2024-02-29 12:34:56.123456'", "2024-02-29 12:34:56.123456", 1114),
        ("TIMESTAMPTZ", "'2024-02-29 18:04:56.123456+05:30'", "2024-02-29 12:34:56.123456+00:00", 1184),
        ("TIME WITHOUT TIME ZONE", "'23:59:59.123456'", "23:59:59.123456", 1083),
        ("TIMESTAMP WITHOUT TIME ZONE", "'2024-02-29 12:34:56.123456'", "2024-02-29 12:34:56.123456", 1114),
        ("TIMESTAMP WITH TIME ZONE", "'2024-02-29 18:04:56.123456+05:30'", "2024-02-29 12:34:56.123456+00:00", 1184),
    ):
        case_id = 'bound_' + ''.join(character.lower() if character.isalnum() else '_' for character in kind).rstrip('_')
        if subcase not in (None, case_id):
            continue
        projection = "CAST($1 AS NUMERIC(12,4))" if oid == 1700 else "$1"
        query(f"PREPARE basic_bound_type({kind}) AS SELECT {projection} AS v FROM business.orders WHERE user_id=1")
        try:
            for argument, expected in ((literal, value), ("NULL", None)):
                sql = f"EXECUTE basic_bound_type({argument})"
                rows, errors, description, _ = client.query(sql)
                assert not errors and len(rows) == 1 and len(rows[0]) == 1, (kind, sql, rows, errors)
                actual = rows[0][0]
                if oid == 1184 and actual is not None and expected is not None:
                    assert datetime.fromisoformat(actual) == datetime.fromisoformat(expected), (sql, actual)
                elif oid == 1700 and actual is not None and expected is not None:
                    assert Decimal(actual) == Decimal(expected), (sql, actual)
                else:
                    assert actual == expected, (sql, actual, expected)
                assert struct.unpack_from("!H", description)[0] == 1, description
                field = description.index(b"\0", 2) + 1
                actual_oid = struct.unpack_from("!I", description, field + 6)[0]
                assert actual_oid == oid, (kind, sql, actual_oid, oid)
                assert description[2:field - 1] == b"v", (kind, sql, description)
                assert struct.unpack_from("!H", description, field + 16)[0] == 0, (kind, sql, description)
                if oid == 1700:
                    typmod = struct.unpack_from("!i", description, field + 12)[0]
                    assert typmod == (12 << 16) + 8, (sql, typmod)
        finally:
            query("DEALLOCATE basic_bound_type")


def check_basic_set_result_types(client, subcase=None):
    matched = False

    def selected(family, operation, *variants):
        nonlocal matched
        case_id = '_'.join(('set', family, operation.lower().replace(' ', '_'), *variants))
        if subcase is None or subcase == case_id:
            matched = True
            return True
        return False

    union_all_cases = (
        ('smallint_integer', 'SMALLINT', 'INTEGER', 'user_id=2', ['1', '2'], 23),
        ('integer_bigint', 'INTEGER', 'BIGINT', 'user_id=2', ['1', '2'], 20),
        ('real_double_single_rhs', 'REAL', 'DOUBLE PRECISION', 'user_id=2', ['1', '2'], 701),
        ('integer_bigint_null', 'INTEGER', 'BIGINT', 'user_id=0', ['1', None], 20),
    )
    cases = [('coercion', case_id, 'UNION ALL', left, right, predicate, expected, oid)
             for case_id, left, right, predicate, expected, oid in union_all_cases]
    cases.extend(
        ('coercion', case_id, operation, left_type, right_type, 'user_id<2', expected, oid)
        for case_id, left_type, right_type, oid in (
            ('smallint_bigint', 'SMALLINT', 'BIGINT', 20),
            ('bigint_smallint', 'BIGINT', 'SMALLINT', 20),
            ('real_double', 'REAL', 'DOUBLE PRECISION', 701),
            ('double_real', 'DOUBLE PRECISION', 'REAL', 701),
        )
        for operation, expected in (
            ('UNION ALL', ['1', '1', None]),
            ('UNION', ['1', None]),
            ('UNION DISTINCT', ['1', None]),
            ('INTERSECT', ['1']),
            ('INTERSECT DISTINCT', ['1']),
            ('INTERSECT ALL', ['1']),
            ('EXCEPT', []),
            ('EXCEPT DISTINCT', []),
            ('EXCEPT ALL', []),
        )
    )
    cases_with_predicates = [('user_id=1', *case) for case in cases]
    for operation, left_empty, right_empty in (
        ('UNION', ['1'], ['1']),
        ('UNION DISTINCT', ['1'], ['1']),
        ('UNION ALL', ['1'], ['1']),
        ('INTERSECT', [], []),
        ('INTERSECT DISTINCT', [], []),
        ('INTERSECT ALL', [], []),
        ('EXCEPT', [], ['1']),
        ('EXCEPT DISTINCT', [], ['1']),
        ('EXCEPT ALL', [], ['1']),
    ):
        cases_with_predicates.extend(
            (left_predicate, 'empty', case_id, operation, 'SMALLINT', 'BIGINT', right_predicate, expected, 20)
            for case_id, left_predicate, right_predicate, expected in (
                ('empty_left', 'user_id<0', 'user_id=1', left_empty),
                ('empty_right', 'user_id=1', 'user_id<0', right_empty),
                ('both_empty', 'user_id<0', 'user_id<0', []),
            )
        )
    for left_predicate, family, case_id, operation, left_type, right_type, right_predicate, expected, oid in cases_with_predicates:
        if not selected(family, operation, case_id):
            continue
        sql = (
            f"SELECT CAST(amount AS {left_type}) AS result FROM business.orders WHERE {left_predicate} "
            f"{operation} SELECT CAST(amount AS {right_type}) AS other FROM business.orders "
            f"WHERE {right_predicate} ORDER BY result NULLS LAST"
        )
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert not errors and rows == [[value] for value in expected], (sql, rows, errors)
        assert tags == [f"SELECT {len(expected)}"], (sql, tags)
        assert struct.unpack_from("!H", description)[0] == 1, description
        end = description.index(b"\0", 2)
        assert description[2:end] == b"result", (sql, description)
        assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description, oid)

    for operation, expected_count in (
        ("UNION", 1), ("UNION DISTINCT", 1), ("UNION ALL", 2),
        ("INTERSECT", 1), ("INTERSECT DISTINCT", 1), ("INTERSECT ALL", 1),
        ("EXCEPT", 0), ("EXCEPT DISTINCT", 0), ("EXCEPT ALL", 0),
    ):
        for case_id, (left, right) in (
            ('invalid_left_literal', ("'bad'", "1::BIGINT")),
            ('invalid_right_literal', ("1::BIGINT", "'bad'")),
        ):
            if not selected('literal', operation, case_id):
                continue
            sql = f"SELECT {left} AS result {operation} SELECT {right} AS other"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["22P02"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        for case_id, (left, right, oid, value) in (
            ('untyped_nulls', ("NULL", "NULL", 25, None)),
            ('typed_null_right', ("NULL", "NULL::BIGINT", 20, None)),
            ('typed_null_left', ("NULL::BIGINT", "NULL", 20, None)),
            ('unknown_left', ("'1'", "1::BIGINT", 20, "1")),
            ('unknown_right', ("1::BIGINT", "'1'", 20, "1")),
        ):
            if not selected('literal', operation, case_id):
                continue
            sql = f"SELECT {left} AS result {operation} SELECT {right} AS other"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == [[value]] * expected_count and description, (sql, rows, errors)
            assert tags == [f"SELECT {expected_count}"], (sql, tags)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert description[2:end] == b"result", (sql, description)
            assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)

    for case_id, (left_type, right_type, left_value, right_value, precision, scale) in (
        ('same_scale', ("NUMERIC(8,2)", "NUMERIC(8,2)", "1.25", "1.25", 8, 2)),
        ('scale_widen_right_equal', ("NUMERIC(8,2)", "NUMERIC(8,3)", "1.25", "1.25", 9, 3)),
        ('scale_widen_left_equal', ("NUMERIC(8,3)", "NUMERIC(8,2)", "1.25", "1.25", 9, 3)),
        ('scale_widen_right_distinct', ("NUMERIC(8,2)", "NUMERIC(8,3)", "1.25", "1.251", 9, 3)),
        ('scale_widen_left_distinct', ("NUMERIC(8,3)", "NUMERIC(8,2)", "1.251", "1.25", 9, 3)),
    ):
        left_number, right_number = Decimal(left_value), Decimal(right_value)
        distinct = sorted({left_number, right_number})
        intersection = [left_number] if left_number == right_number else []
        difference = [] if intersection else [left_number]
        for operation, expected in (
            ("UNION", distinct),
            ("UNION DISTINCT", distinct),
            ("UNION ALL", sorted([left_number, right_number])),
            ("INTERSECT", intersection),
            ("INTERSECT DISTINCT", intersection),
            ("INTERSECT ALL", intersection),
            ("EXCEPT", difference),
            ("EXCEPT DISTINCT", difference),
            ("EXCEPT ALL", difference),
        ):
            if not selected('decimal', operation, case_id):
                continue
            sql = (
                f"SELECT {left_value}::{left_type} AS result FROM business.orders WHERE user_id=1 {operation} "
                f"SELECT {right_value}::{right_type} AS other FROM business.orders WHERE user_id=1 ORDER BY 1"
            )
            rows, errors, description, _ = client.query(sql)
            assert not errors and [Decimal(value) for (value,) in rows] == expected, (sql, rows, errors)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == 1700, (sql, description)
            assert struct.unpack_from("!i", description, field + 12)[0] == (precision << 16) + scale + 4, (sql, description)

    integer = "SELECT 9007199254740993::BIGINT AS n FROM business.orders WHERE user_id=1"
    decimal = "SELECT 9007199254740992.50::NUMERIC(20,2) AS n FROM business.orders WHERE user_id=1"
    integer_value = [Decimal("9007199254740993")]
    decimal_value = [Decimal("9007199254740992.50")]
    for case_id, (first, second, first_value) in (
        ('bigint_then_decimal', (integer, decimal, integer_value)),
        ('decimal_then_bigint', (decimal, integer, decimal_value)),
    ):
        for operation, expected in (
            ("UNION", [decimal_value, integer_value]),
            ("UNION DISTINCT", [decimal_value, integer_value]),
            ("UNION ALL", [decimal_value, integer_value]),
            ("INTERSECT", []),
            ("INTERSECT DISTINCT", []),
            ("INTERSECT ALL", []),
            ("EXCEPT", [first_value]),
            ("EXCEPT DISTINCT", [first_value]),
            ("EXCEPT ALL", [first_value]),
        ):
            if not selected('decimal', operation, case_id):
                continue
            sql = f"{first} {operation} {second} ORDER BY n"
            rows, errors, description, _ = client.query(sql)
            assert not errors and len(rows) == len(expected), (sql, rows, errors)
            assert [[Decimal(value)] for (value,) in rows] == expected, (sql, rows)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == 1700, (sql, description)

    for type_id, (sql_type, oid) in (
        ('real', ("REAL", 700)),
        ('double', ("DOUBLE PRECISION", 701)),
    ):
        for value_id, (left_value, right_value) in (
            ('nan', ("NaN", "NaN")),
            ('signed_zero', ("-0", "0")),
        ):
            for operation, count in (
                ("UNION", 1), ("UNION DISTINCT", 1), ("UNION ALL", 2),
                ("INTERSECT", 1), ("INTERSECT DISTINCT", 1), ("INTERSECT ALL", 1),
                ("EXCEPT", 0), ("EXCEPT DISTINCT", 0), ("EXCEPT ALL", 0),
            ):
                if not selected('floating', operation, type_id, value_id):
                    continue
                sql = (
                    f"SELECT '{left_value}'::{sql_type} AS n FROM business.orders WHERE user_id=1 {operation} "
                    f"SELECT '{right_value}'::{sql_type} AS n FROM business.orders WHERE user_id=1"
                )
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and len(rows) == count and tags == [f"SELECT {count}"], (sql, rows, errors, tags)
                for (value,) in rows:
                    actual = Decimal(value)
                    assert actual.is_nan() if left_value == "NaN" else actual.is_zero(), (sql, value)
                field = description.index(b"\0", 2) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)

    date_branch = "SELECT DATE '1969-12-31' AS n FROM business.orders WHERE user_id=1"
    timestamp_branch = "SELECT TIMESTAMP '1969-12-31 00:00:00' AS n FROM business.orders WHERE user_id=1"
    utc_branch = "SELECT TIMESTAMPTZ '1969-12-31 23:59:59.999999+00' AS n FROM business.orders WHERE user_id=1"
    offset_branch = "SELECT TIMESTAMPTZ '1970-01-01 07:59:59.999999+08' AS n FROM business.orders WHERE user_id=1"
    midnight = datetime(1969, 12, 31)
    instant = datetime.fromisoformat("1969-12-31 23:59:59.999999+00:00")
    for case_id, (left_branch, right_branch, expected_time, oid) in (
        ('date_then_timestamp', (date_branch, timestamp_branch, midnight, 1114)),
        ('timestamp_then_date', (timestamp_branch, date_branch, midnight, 1114)),
        ('timestamptz_same_instant', (utc_branch, offset_branch, instant, 1184)),
    ):
        for operation, count in (
            ("UNION", 1), ("UNION DISTINCT", 1), ("UNION ALL", 2),
            ("INTERSECT", 1), ("INTERSECT DISTINCT", 1), ("INTERSECT ALL", 1),
            ("EXCEPT", 0), ("EXCEPT DISTINCT", 0), ("EXCEPT ALL", 0),
        ):
            if not selected('temporal', operation, case_id):
                continue
            sql = f"{left_branch} {operation} {right_branch}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and tags == [f"SELECT {count}"], (sql, errors, tags)
            assert [datetime.fromisoformat(value) for (value,) in rows] == [expected_time] * count, (sql, rows)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)

    left_pair = (
        "SELECT user_id::SMALLINT AS k,amount::DOUBLE PRECISION AS v "
        "FROM business.orders WHERE user_id=1"
    )
    right_pair = (
        "SELECT user_id::BIGINT AS other_k,amount::REAL AS other_v "
        "FROM business.orders WHERE user_id=1"
    )
    pair = ["1", "1"]
    for operation, expected in (
        ("UNION", [pair]),
        ("UNION DISTINCT", [pair]),
        ("UNION ALL", [pair, pair]),
        ("INTERSECT", [pair]),
        ("INTERSECT DISTINCT", [pair]),
        ("INTERSECT ALL", [pair]),
        ("EXCEPT", []),
        ("EXCEPT DISTINCT", []),
        ("EXCEPT ALL", []),
    ):
        if not selected('two_column', operation):
            continue
        sql = f"{left_pair} {operation} {right_pair}"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert not errors and rows == expected, (sql, rows, errors)
        assert tags == [f"SELECT {len(expected)}"], (sql, tags)
        assert struct.unpack_from("!H", description)[0] == 2, (sql, description)
        offset = 2
        for name, oid in ((b"k", 20), (b"v", 701)):
            end = description.index(b"\0", offset)
            assert description[offset:end] == name, (sql, description)
            assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
            offset = end + 1 + struct.calcsize("!IhIhih")

    left = "SELECT user_id FROM business.orders WHERE user_id=1"
    for operation in (
        "UNION", "UNION DISTINCT", "UNION ALL",
        "INTERSECT", "INTERSECT DISTINCT", "INTERSECT ALL",
        "EXCEPT", "EXCEPT DISTINCT", "EXCEPT ALL",
    ):
        matched_before_errors = matched
        wide_branch = "SELECT user_id,amount FROM business.orders WHERE user_id=1"
        for case_id, (first, second, state) in (
            ('left_narrower', (left, wide_branch, "42601")),
            ('right_narrower', (wide_branch, left, "42601")),
            ('incompatible_single_column', (left, "SELECT TRUE FROM business.orders WHERE user_id=1", "42804")),
            ('incompatible_right_second_column', ("SELECT 1,2::BIGINT", "SELECT 1,TRUE", "42804")),
            ('incompatible_left_second_column', ("SELECT 1,TRUE", "SELECT 1,2::BIGINT", "42804")),
        ):
            if not selected('error', operation, case_id):
                continue
            sql = f"{first} {operation} {second}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert tags == [], (sql, tags)
            assert not rows and not description and [error["C"] for error in errors] == [state], (
                sql, rows, errors, description,
            )
        body = (
            f"SELECT user_id AS first_key FROM business.orders AS l WHERE user_id=1 {operation} "
            "SELECT user_id AS second_key FROM business.orders WHERE user_id=1"
        )
        ambiguous = (
            f"SELECT user_id AS k, amount AS k FROM business.orders WHERE user_id=1 {operation} "
            "SELECT user_id, amount FROM business.orders WHERE user_id=1"
        )
        for case_id, (sql, state) in (
            ('right_alias', (f"{body} ORDER BY second_key", "42703")),
            ('ordinal_out_of_range', (f"{body} ORDER BY 2", "42P10")),
            ('expression', (f"{body} ORDER BY first_key+1", "0A000")),
            ('source_qualifier', (f"{body} ORDER BY l.user_id", "42P01")),
            ('ambiguous_alias', (f"{ambiguous} ORDER BY k", "42702")),
        ):
            if not selected('error', operation, case_id):
                continue
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [state], (sql, errors)
            assert not rows and description is None and tags == [], (sql, rows, description, tags)

        if subcase is None or (matched and not matched_before_errors):
            rows, errors, description, _ = client.query(left)
            assert not errors and rows == [["1"]] and description, (left, rows, errors)
    if subcase is not None and not matched:
        raise ValueError(f'unknown set result metadata subcase: {subcase}')


def run_types(*, client, db, file, literal, query, subcase=None):
    def check_bound_type_metadata():
        check_basic_bound_types(client, query)

    def check_set_result_metadata():
        check_basic_set_result_types(client)

    def check_scalar_constants():
        for case_id, expression, expected in (
            ('bigint_scalar_constant', "7::BIGINT", "7"),
            ('unicode_scalar_constant', "'你好'::TEXT", "你好"),
            ('null_bigint_scalar_constant', "NULL::BIGINT", None),
            ('null_text_scalar_constant', "NULL::TEXT", None),
        ):
            if subcase not in (None, 'scalar_constants', case_id):
                continue
            body = f"SELECT {expression} FROM business.items"
            sql = f"SELECT ({body} WHERE id<2)"
            tags = []
            rows, errors, _, _ = client.query(sql, command_tags=tags)
            assert not rows and [error["C"] for error in errors] == ["21000"], (sql, rows, errors)
            assert "SCALAR_SUBQUERY_TOO_MANY_ROWS" in errors[0]["M"] and tags == [], (sql, errors, tags)
            assert query(f"SELECT ({body} WHERE id=1)") == [[expected]]
            distinct_sql = f"SELECT (SELECT DISTINCT {expression} FROM business.items WHERE id<2)"
            assert query(distinct_sql) == [[expected]], distinct_sql

    def check_dynamic_and_literal_type_mapping():
        for source_id, prefix, relation, order_key in (
            ("relation", "", "business.items", "id"),
            ("cte", "WITH sample(k,v) AS (VALUES (2::BIGINT,'b'::TEXT),(1::BIGINT,NULL::TEXT)) ", "sample", "k"),
        ):
            for limit in (2, 0):
                if subcase not in (None, 'dynamic_and_literal_type_mapping', f'table_{source_id}_{limit}'):
                    continue
                suffix = f" ORDER BY {order_key} LIMIT {limit}"
                select_sql = f"{prefix}SELECT * FROM {relation}{suffix}"
                expected, errors, expected_description, _ = client.query(select_sql)
                assert not errors and len(expected) == limit and expected_description, (select_sql, expected, errors)

                sql = f"{prefix}TABLE {relation}{suffix}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == expected, (sql, rows, errors, expected)
                assert description == expected_description, (sql, description, expected_description)
                assert tags == [f"SELECT {limit}"], (sql, tags)

    def check_unsupported_text_casts():
        for literal, target in (
            ("'1.25'::TEXT", "NUMERIC(10,2)"),
            ("'1.25'::TEXT", "REAL"),
            ("'1.25'::TEXT", "DOUBLE PRECISION"),
            ("1::SMALLINT", "TEXT"),
            ("1::INTEGER", "TEXT"),
            ("1.25::NUMERIC(10,2)", "TEXT"),
            ("1.25::REAL", "TEXT"),
            ("1.25::DOUBLE PRECISION", "TEXT"),
            ("'12:00:00'::TEXT", "TIME"),
            ("'2024-02-29 12:00:00'::TEXT", "TIMESTAMP"),
            ("'2024-02-29 12:00:00+00'::TEXT", "TIMESTAMPTZ"),
            ("'00000000-0000-0000-0000-000000000001'::TEXT", "UUID"),
            (r"'\x00ff'::TEXT", "BYTEA"),
            ("DATE '2024-02-29'", "TEXT"),
            ("TIME '12:00:00'", "TEXT"),
            ("TIMESTAMP '2024-02-29 12:00:00'", "TEXT"),
            ("TIMESTAMPTZ '2024-02-29 12:00:00+00'", "TEXT"),
            ("UUID '00000000-0000-0000-0000-000000000001'", "TEXT"),
            (r"BYTEA '\x00ff'", "TEXT"),
        ):
            sql = f"SELECT CAST(CASE WHEN label IS NOT NULL THEN {literal} END AS {target}) FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)

    def check_temporal_cast_admission():
        date = "DATE '2024-02-29'"
        timestamp = "TIMESTAMP '2024-02-29 23:59:59.999999'"
        zoned_timestamp = "TIMESTAMPTZ '2024-03-01 00:00:00+01'"
        for literal, target in (
            (date, "TIMESTAMPTZ"),
            (timestamp, "TIME"),
            (timestamp, "TIMESTAMPTZ"),
            (zoned_timestamp, "DATE"),
            (zoned_timestamp, "TIME"),
            (zoned_timestamp, "TIMESTAMP"),
        ):
            sql = f"SELECT CAST(CASE WHEN label IS NOT NULL THEN {literal} END AS {target}) FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)

    def check_column_cast_admission():
        for expression in ("CAST(active AS TEXT)", "active::TEXT", "CAST(label AS BOOLEAN)", "label::BOOLEAN"):
            sql = f"SELECT {expression} FROM business.items WHERE id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query("SELECT label='你好' FROM business.items WHERE id=1") == [["t"]]

    def check_conditional_type_errors():
        for expression, sqlstate in (
            ("CASE WHEN x=1 THEN x ELSE y END", "42804"),
            ("CASE x WHEN y THEN 1 ELSE 0 END", "42883"),
            ("COALESCE(x,y)", "42804"),
            ("GREATEST(x,y)", "42804"),
            ("LEAST(x,y)", "42804"),
            ("NULLIF(x,y)", "42883"),
        ):
            sql = f"SELECT {expression} FROM (VALUES (1,TRUE)) AS v(x,y)"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [sqlstate], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)

    def check_widened_case_types():
        for narrow, wide, narrow_oid, wide_oid in (
            ("SMALLINT", "INTEGER", 21, 23), ("SMALLINT", "BIGINT", 21, 20), ("INTEGER", "BIGINT", 23, 20),
        ):
            source = (
                f"(VALUES (1,1::{narrow},1::{wide}),(2,1::{narrow},2::{wide}),"
                f"(3,1::{narrow},NULL),(4,NULL,2::{wide})) AS v(id,a,b)"
            )
            for arguments, expected, oid in (
                ("a,b", [[None], ["1"], ["1"], [None]], narrow_oid),
                ("b,a", [[None], ["2"], [None], ["2"]], wide_oid),
            ):
                sql = f"SELECT NULLIF({arguments}) FROM {source} ORDER BY id"
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == expected, (sql, rows, errors)
                end = description.index(b"\0", 2)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)

    def check_widened_conditional_values():
        for narrow, wide, oid, low, high in (
            ("SMALLINT", "INTEGER", 23, "1", "2"),
            ("SMALLINT", "BIGINT", 20, "1", "2"),
            ("INTEGER", "BIGINT", 20, "1", "2"),
            ("BIGINT", "NUMERIC(20,1)", 1700, "9007199254740993", "9007199254740993.5"),
            ("NUMERIC(6,2)", "REAL", 700, "0.5", "2.25"),
            ("NUMERIC(6,2)", "DOUBLE PRECISION", 701, "0.5", "2.25"),
            ("REAL", "DOUBLE PRECISION", 701, "0.5", "2.25"),
        ):
            source = f"(VALUES (1,{low}::{narrow},{high}::{wide}),(2,NULL::{narrow},NULL::{wide})) AS v(id,a,b)"
            for function, expected in (("GREATEST", high), ("LEAST", low)):
                for arguments in ("a,b", "b,a"):
                    sql = f"SELECT {function}({arguments}) FROM {source} ORDER BY id"
                    rows, errors, description, _ = client.query(sql)
                    assert not errors and len(rows) == 2 and rows[1] == [None], (sql, rows, errors)
                    assert len(rows[0]) == 1 and rows[0][0] is not None, (sql, rows)
                    assert Decimal(rows[0][0]) == Decimal(expected), (sql, rows, expected)
                    end = description.index(b"\0", 2)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
            coalesce_source = (
                f"(VALUES (1,{low}::{narrow},{high}::{wide}),(2,NULL,{high}::{wide}),"
                f"(3,{low}::{narrow},NULL),(4,NULL,NULL)) AS v(id,a,b)"
            )
            for arguments, first in (("a,b", low), ("b,a", high)):
                sql = f"SELECT COALESCE({arguments}) FROM {coalesce_source} ORDER BY id"
                rows, errors, description, _ = client.query(sql)
                assert not errors and len(rows) == 4, (sql, rows, errors)
                actual = [None if value is None else Decimal(value) for (value,) in rows]
                assert actual == [Decimal(first), Decimal(high), Decimal(low), None], (sql, rows)
                end = description.index(b"\0", 2)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)

    def check_requires_boolean_predicate():
        for expression in (
            "SELECT k FROM (VALUES (1)) AS v(k) WHERE k",
            "SELECT k FROM (VALUES (1)) AS v(k) GROUP BY k HAVING k",
            "SELECT COUNT(*) FILTER (WHERE k) FROM (VALUES (1)) AS v(k)",
            "SELECT CASE WHEN k THEN 1 ELSE 0 END FROM (VALUES (1)) AS v(k)",
        ):
            tags = []
            rows, errors, description, _ = client.query(expression, command_tags=tags)
            assert [error["C"] for error in errors] == ["42804"], (expression, errors)
            assert not rows and description is None and not tags, (expression, rows, description, tags)

    def check_join_condition_requires_boolean():

        for join in ("INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"):
            source = f"(VALUES (1)) AS a(k) {join} (VALUES (1)) AS b(k)"
            sql = f"SELECT a.k,b.k FROM {source} ON a.k"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42804"], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
            assert query(f"SELECT a.k,b.k FROM {source} ON a.k=b.k") == [["1", "1"]]

    def check_cross_and_natural_restrictions():
        for join in ("CROSS JOIN", "NATURAL JOIN"):
            for clause in (" ON TRUE", " USING (k)"):
                sql = f"SELECT * FROM (VALUES (1)) AS a(k) {join} (VALUES (1)) AS b(k){clause}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["42601"], (sql, errors)
                assert not rows and description is None and not tags, (sql, rows, description, tags)
        assert query("SELECT * FROM (VALUES (1)) AS a(k) CROSS JOIN (VALUES (2)) AS b(k)") == [["1", "2"]]

        for join in ("CROSS JOIN", ","):
            source = f"(VALUES (1)) AS a(k) {join} (VALUES (2)) AS b(k)"
            for sql in (
                f"SELECT k FROM {source}",
                f"SELECT a.k AS left_key, b.k AS right_key FROM {source} ORDER BY k",
            ):
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["42702"], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            assert query(f"SELECT a.k, b.k FROM {source} ORDER BY a.k") == [["1", "2"]], source

    def check_bound_using_joins():
        for join in ("INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"):
            for left, right, keys, state in (
                ("(VALUES (1)) a(m)", "(VALUES (1)) b(k)", "k", "42703"),
                ("(VALUES (1)) a(k)", "(VALUES (1)) b(m)", "k", "42703"),
                ("(VALUES (1)) a(k)", "(VALUES (1)) b(k)", "k,k", "42701"),
                ("(VALUES (1,2)) a(k,k)", "(VALUES (1)) b(k)", "k", "42702"),
                ("(VALUES (1)) a(k)", "(VALUES (1,2)) b(k,k)", "k", "42702"),
            ):
                sql = f"SELECT * FROM {left} {join} {right} USING ({keys})"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == [state], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            sql = f"SELECT k FROM (VALUES (1)) a(k) {join} (VALUES (1)) b(k) USING (k)"
            assert query(sql) == [["1"]], sql

    def check_natural_join_shapes():
        for join in ("NATURAL INNER JOIN", "NATURAL LEFT JOIN", "NATURAL RIGHT JOIN", "NATURAL FULL JOIN"):
            for left, right in (
                ("(VALUES (1,2)) a(k,k)", "(VALUES (1)) b(k)"),
                ("(VALUES (1)) a(k)", "(VALUES (1,2)) b(k,k)"),
            ):
                sql = f"SELECT * FROM {left} {join} {right}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["42702"], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            for left, right in (
                ("(VALUES (1,10,20)) a(k,v,v)", "(VALUES (1,30)) b(k,w)"),
                ("(VALUES (1,10)) a(k,w)", "(VALUES (1,20,30)) b(k,v,v)"),
            ):
                sql = f"SELECT * FROM {left} {join} {right}"
                assert query(sql) == [["1", "10", "20", "30"]], sql

    def check_join_output_name_resolution():
        for join in ("INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"):
            source = f'(VALUES (1)) a(k) {join} (VALUES (1)) b(k) USING (k) AS "MergedKey"'
            sql = f'SELECT "MergedKey".k FROM {source}'
            assert query(sql) == [["1"]], sql
            sql = f"SELECT MergedKey.k FROM {source}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42P01"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)

        for join in ("INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"):
            source = f'(VALUES (1,10)) a("Key",l) {join} (VALUES (1,20)) b("Key",r)'
            sql = f'SELECT * FROM {source} USING ("Key")'
            assert query(sql) == [["1", "10", "20"]], sql
            sql = f"SELECT * FROM {source} USING (Key)"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42703"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)

        for join in ("NATURAL INNER JOIN", "NATURAL LEFT JOIN", "NATURAL RIGHT JOIN", "NATURAL FULL JOIN"):
            left = '(VALUES (1,10)) a("Key",l)'
            for right, expected in (
                ('(VALUES (1,20)) b("Key",r)', [["1", "10", "20"]]),
                ("(VALUES (2,20)) b(Key,r)", [["1", "10", "2", "20"]]),
            ):
                sql = f"SELECT * FROM {left} {join} {right}"
                assert query(sql) == expected, sql

    def check_values_join_constant_false():
        for join in ("INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"):
            sql = (
                f"SELECT a.k, b.k, c.k FROM (VALUES (1)) a(k), (VALUES (2)) b(k) "
                f"{join} (VALUES (2)) c(k) ON b.k = c.k"
            )
            assert query(sql) == [["1", "2", "2"]], sql
            invalid = sql.replace("ON b.k", "ON a.k")
            tags = []
            rows, errors, description, _ = client.query(invalid, command_tags=tags)
            assert [error["C"] for error in errors] == ["42P01"], (invalid, errors)
            assert rows == [] and description is None and tags == [], (invalid, rows, description, tags)
            explicit = invalid.replace("a(k), ", "a(k) CROSS JOIN ").replace("(VALUES (2)) c(k)", "(VALUES (1)) c(k)")
            assert query(explicit) == [["1", "2", "1"]], explicit

    def check_join_empty_inputs():
        for join, left_empty, right_empty in (
            ("NATURAL INNER JOIN", [], []),
            ("NATURAL LEFT JOIN", [], [["1", "10", None]]),
            ("NATURAL RIGHT JOIN", [["2", None, "20"]], []),
            ("NATURAL FULL JOIN", [["2", None, "20"]], [["1", "10", None]]),
        ):
            for left_filter, right_filter, expected in (
                (" WHERE FALSE", "", left_empty),
                ("", " WHERE FALSE", right_empty),
                (" WHERE FALSE", " WHERE FALSE", []),
            ):
                sql = (
                    f"SELECT * FROM (SELECT 1 AS k, 10 AS l{left_filter}) a "
                    f"{join} (SELECT 2 AS k, 20 AS r{right_filter}) b"
                )
                assert query(sql) == expected, (sql, expected)

    def check_grouping_aliases():

        group_source = "FROM (VALUES (1), (1), (2)) v(x) GROUP BY k"
        sql = f"SELECT x AS k, x AS k, COUNT(*) {group_source} ORDER BY 1"
        assert query(sql) == [["1", "1", "2"], ["2", "2", "1"]], sql
        sql = f"SELECT x AS k, x + 1 AS k, COUNT(*) {group_source}"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["42702"], (sql, errors)
        assert rows == [] and description is None and tags == [], (sql, rows, description, tags)

    def check_grouping_ordinals_and_duplicate_keys():
        grouped_query = "SELECT x, COUNT(*) FROM (VALUES (1), (1), (2)) v(x) GROUP BY"
        for position, state in ((-1, "42P10"), (0, "42P10"), (3, "42P10"), (2, "42803")):
            sql = f"{grouped_query} {position}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [state], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query(f"{grouped_query} 1 ORDER BY 1") == [["1", "2"], ["2", "1"]]

        for keys in ("x, x", "ALL x, x", "DISTINCT x, x", "1, 1", "x, 1"):
            sql = (
                "SELECT x AS k, COUNT(*), COUNT(x) "
                "FROM (VALUES (1), (1), (2), (NULL::INTEGER), (NULL)) v(x) "
                f"GROUP BY {keys} ORDER BY 1 NULLS LAST"
            )
            assert query(sql) == [["1", "2", "2"], ["2", "1", "1"], [None, "2", "0"]], sql

        for condition, expected in (
            ("flag", [["t", "2"]]),
            ("NOT flag", [["f", "1"]]),
            ("flag IS NULL", [[None, "2"]]),
            ("TRUE", [["f", "1"], ["t", "2"], [None, "2"]]),
            ("FALSE", []),
            ("NULL::BOOLEAN", []),
        ):
            sql = (
                "SELECT flag, COUNT(*) FROM (VALUES (TRUE), (TRUE), (FALSE), "
                "(NULL::BOOLEAN), (NULL)) v(flag) "
                f"GROUP BY flag HAVING {condition} ORDER BY flag NULLS LAST"
            )
            assert query(sql) == expected, (sql, expected)

    def check_sort_ordinals():
        order_source = "SELECT x, y FROM (VALUES (1,20), (2,10)) v(x,y) ORDER BY"
        for position in (-1, 0, 3):
            sql = f"{order_source} {position}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42P10"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query(f"{order_source} 1") == [["1", "20"], ["2", "10"]]
        assert query(f"{order_source} 2") == [["2", "10"], ["1", "20"]]

    def check_ambiguous_sort_aliases():
        sort_source = "FROM (VALUES (1), (3), (2)) v(x)"
        sql = f"SELECT x AS k, x AS k {sort_source} ORDER BY k DESC"
        assert query(sql) == [["3", "3"], ["2", "2"], ["1", "1"]], sql
        distinct_outputs = f"SELECT x AS k, -x AS k {sort_source}"
        sql = f"{distinct_outputs} ORDER BY k"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["42702"], (sql, errors)
        assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query(f"{distinct_outputs} ORDER BY 2") == [["3", "-3"], ["2", "-2"], ["1", "-1"]]

    def check_distinct_and_distinct_on():
        distinct_source = (
            "SELECT DISTINCT x % 2 AS parity FROM (VALUES (3), (2), (1), (4), "
            "(NULL::INTEGER), (NULL)) AS v(x)"
        )
        for key in ("x % 2", "parity", "1"):
            sql = f"{distinct_source} ORDER BY {key} DESC NULLS LAST"
            assert query(sql) == [["1"], ["0"], [None]], sql

        distinct_on_source = (
            "SELECT DISTINCT ON (a,b) a,b,payload "
            "FROM (VALUES (1,2,10), (1,2,20), (1,1,30), (2,1,40)) v(a,b,payload)"
        )
        for keys in ("b,a,payload DESC", "2,1,3 DESC"):
            sql = f"{distinct_on_source} ORDER BY {keys}"
            assert query(sql) == [["1", "1", "30"], ["2", "1", "40"], ["1", "2", "20"]], sql
        for keys in ("a,payload,b", "1,3,2"):
            sql = f"{distinct_on_source} ORDER BY {keys}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42P10"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)

    def check_fetch_first_and_next():
        fetch_source = "SELECT x FROM (VALUES (2), (1), (2), (3)) v(x) ORDER BY x OFFSET 1 ROW"
        for position in ("FIRST", "NEXT"):
            only_sql = f"{fetch_source} FETCH {position} ROWS ONLY"
            ties_sql = f"{fetch_source} FETCH {position} ROWS WITH TIES"
            assert query(only_sql) == [["2"]], only_sql
            assert query(ties_sql) == [["2"], ["2"]], ties_sql

    def check_foldable_pagination():
        page_source = "SELECT x FROM (VALUES (3), (1), (2)) v(x) ORDER BY x"
        for clause, expected in (
            ("LIMIT ({})", [["1"]]),
            ("OFFSET ({})", [["2"], ["3"]]),
            ("FETCH FIRST ({}) ROW ONLY", [["1"]]),
            ("FETCH NEXT ({}) ROW ONLY", [["1"]]),
        ):
            sql = f"{page_source} {clause.format('TRUE')}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42804"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            valid = f"{page_source} {clause.format('1::BIGINT')}"
            assert query(valid) == expected, (valid, expected)

    def check_null_fetch_bounds():
        null_fetch_source = "SELECT x FROM (VALUES (2), (1), (2), (3)) v(x) ORDER BY x"
        for offset, expected in ((1, [["2"], ["2"], ["3"]]), (4, [])):
            for ending in ("ONLY", "WITH TIES"):
                sql = f"{null_fetch_source} OFFSET {offset} ROWS FETCH NEXT (NULL::BIGINT) ROWS {ending}"
                assert query(sql) == expected, (sql, expected)

    def check_large_limit_and_offset():
        large_page_source = "SELECT x FROM (VALUES (2), (1), (2), (3)) v(x) ORDER BY x"
        max_count = "9223372036854775807"
        for suffix, expected in (
            (f"LIMIT {max_count}", [["1"], ["2"], ["2"], ["3"]]),
            (f"OFFSET {max_count} ROWS", []),
            (f"FETCH FIRST {max_count} ROWS ONLY", [["1"], ["2"], ["2"], ["3"]]),
            (f"OFFSET 1 ROW LIMIT {max_count}", [["2"], ["2"], ["3"]]),
            (f"OFFSET 1 ROW FETCH NEXT {max_count} ROWS WITH TIES", [["2"], ["2"], ["3"]]),
        ):
            sql = f"{large_page_source} {suffix}"
            assert query(sql) == expected, (sql, expected)

        # Before grouping sets are expanded, the single input row is not a
        # cardinality bound on the two result groups.
        grouped_page = (
            "SELECT x,COUNT(*) FROM (VALUES (1)) v(x) GROUP BY GROUPING SETS ((x),()) "
            f"ORDER BY x OFFSET 1 ROW LIMIT {max_count}"
        )
        tags = []
        rows, errors, _, _ = client.query(grouped_page, command_tags=tags)
        assert not rows and not tags and len(errors) == 1, (grouped_page, rows, errors, tags)
        assert errors[0]["C"] == "0A000" and "LIMIT + OFFSET exceeds INT64_MAX" in errors[0]["M"], errors

    def check_pagination_rejects_row_column():
        page_column_source = "SELECT x FROM (VALUES (2), (1), (3)) v(x) ORDER BY x"
        for clause in ("LIMIT (v.x)", "OFFSET (v.x) ROWS", "FETCH FIRST (v.x) ROWS ONLY",
                       "FETCH NEXT (v.x) ROWS WITH TIES"):
            sql = f"{page_column_source} {clause}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42P10"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query(f"{page_column_source} LIMIT 1") == [["1"]]

    def check_star_source_visibility():
        for source, missing_aliases, visible, expected in (
            ("(VALUES (1,2)) v(a,b)", ("missing",), "v", [["1", "2"]]),
            ("((VALUES (1)) a(k) JOIN (VALUES (1)) b(k) USING (k)) j", ("a", "b"), "j", [["1"]]),
        ):
            for qualifier in missing_aliases:
                sql = f"SELECT {qualifier}.* FROM {source}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["42P01"], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            sql = f"SELECT {visible}.* FROM {source}"
            assert query(sql) == expected, (sql, expected)

        quoted_star_source = 'FROM (VALUES (1,2)) AS "InputRows"(a,b)'
        for sql, state in (
            ("SELECT *", "42601"),
            ("SELECT 1, *", "42601"),
            (f"SELECT InputRows.* {quoted_star_source}", "42P01"),
        ):
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [state], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query("SELECT 1") == [["1"]]
        sql = f'SELECT "InputRows".* {quoted_star_source}'
        assert query(sql) == [["1", "2"]], sql

    def check_joined_projection():
        for kind, right_key, joined in (
            ("INNER", 1, (("1", "left", "1", "t"),)),
            ("LEFT", 2, (("1", "left", None, None),)),
            ("RIGHT", 2, ((None, None, "2", "t"),)),
            ("FULL", 2, (("1", "left", None, None), (None, None, "2", "t"))),
        ):
            source = (
                "FROM (VALUES (1,'left'::TEXT)) a(k,l) "
                f"{kind} JOIN (VALUES ({right_key},TRUE)) b(k,r) USING (k)"
            )
            for projection, fields, expected in (
                ("*", ((b"k", 23), (b"l", 25), (b"r", 16)),
                 [[left_key or right_key_value, left, right] for left_key, left, right_key_value, right in joined]),
                ("a.*, b.*", ((b"k", 23), (b"l", 25), (b"k", 23), (b"r", 16)),
                 [list(row) for row in joined]),
                ("b.*, a.*", ((b"k", 23), (b"r", 16), (b"k", 23), (b"l", 25)),
                 [[right_key_value, right, left_key, left] for left_key, left, right_key_value, right in joined]),
            ):
                sql = f"SELECT {projection} {source} ORDER BY COALESCE(a.k,b.k)"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == expected and description, (sql, rows, errors)
                assert tags == [f"SELECT {len(expected)}"], (sql, tags)
                assert struct.unpack_from("!H", description)[0] == len(fields), (sql, description)
                offset = 2
                for name, oid in fields:
                    end = description.index(b"\0", offset)
                    assert description[offset:end] == name, (sql, description)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
                    offset = end + 19

    def check_values_type_and_width_errors():
        for values_body in ("VALUES (1),(2,3)", "VALUES (1,2),(3)"):
            sql = f"WITH v AS ({values_body}) SELECT * FROM v"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["42601"], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        sql = "WITH v AS (VALUES (1),(TRUE)) SELECT * FROM v"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["42804"], (sql, errors)
        assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
        assert query("WITH v AS (VALUES (1,2),(3,4)) SELECT * FROM v ORDER BY 1") == [["1", "2"], ["3", "4"]]

    def check_all_null_cte_types():
        all_null_cte = "WITH v(a,b) AS (VALUES (NULL,NULL::BIGINT),(NULL,NULL)) SELECT * FROM v"
        for suffix, expected in (("", [[None, None], [None, None]]), (" WHERE FALSE", [])):
            sql = all_null_cte + suffix
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == expected and description, (sql, rows, errors)
            assert tags == [f"SELECT {len(expected)}"], (sql, tags)
            assert struct.unpack_from("!H", description)[0] == 2, (sql, description)
            offset = 2
            for name, oid in ((b"a", 25), (b"b", 20)):
                end = description.index(b"\0", offset)
                assert description[offset:end] == name, (sql, description)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
                offset = end + 19

    def check_using_key_type_compatibility():
        for left, right in (("1", "TRUE"), ("TRUE", "1")):
            for join, qualification in (("JOIN", " USING (k)"), ("NATURAL JOIN", "")):
                sql = f"SELECT k FROM (VALUES ({left})) AS a(k) {join} (VALUES ({right})) AS b(k){qualification}"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error["C"] for error in errors] == ["42883"], (sql, errors)
                assert not rows and description is None and not tags, (sql, rows, description, tags)

        for left_type, right_type, left_oid, right_oid, merged_oid in (
            ("SMALLINT", "SMALLINT", 21, 21, 21),
            ("SMALLINT", "INTEGER", 21, 23, 23),
            ("SMALLINT", "BIGINT", 21, 20, 20),
            ("INTEGER", "SMALLINT", 23, 21, 23),
            ("INTEGER", "INTEGER", 23, 23, 23),
            ("INTEGER", "BIGINT", 23, 20, 20),
            ("BIGINT", "SMALLINT", 20, 21, 20),
            ("BIGINT", "INTEGER", 20, 23, 20),
            ("BIGINT", "BIGINT", 20, 20, 20),
        ):
            sql = (
                "SELECT k,a.k AS left_key,b.k AS right_key "
                f"FROM (VALUES (1::{left_type}),(2::{left_type})) AS a(k) "
                f"FULL JOIN (VALUES (2::{right_type}),(3::{right_type})) AS b(k) USING (k) ORDER BY k"
            )
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [["1", "1", None], ["2", "2", "2"], ["3", None, "3"]], (sql, rows, errors)
            assert struct.unpack_from("!H", description)[0] == 3, (sql, description)
            offset = 2
            for name, oid in ((b"k", merged_oid), (b"left_key", left_oid), (b"right_key", right_oid)):
                end = description.index(b"\0", offset)
                assert description[offset:end] == name, (sql, description)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
                offset = end + 19

    def check_joined_relation_alias_visibility():
        joined = (
            "((VALUES (1,10),(2,20)) a(x,l) FULL JOIN "
            "(VALUES (2,200),(3,300)) b(x,r) USING (x))"
        )
        for projection, alias, sqlstate in (
            ("a.x", "j(k)", "42P01"),
            ("b.x", "j(k)", "42P01"),
            ("j.x", "j(k)", "42703"),
            ("j.*", "j(k,lv,rv,extra)", "42P10"),
        ):
            sql = f"SELECT {projection} FROM {joined} AS {alias}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [sqlstate], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
        sql = f"SELECT j.* FROM {joined} AS j(k,lv,rv) ORDER BY j.k"
        rows, errors, description, _ = client.query(sql)
        assert not errors and rows == [["1", "10", None], ["2", "20", "200"], ["3", None, "300"]], (sql, rows, errors)
        assert struct.unpack_from("!H", description)[0] == 3, (sql, description)
        offset = 2
        for name in (b"k", b"lv", b"rv"):
            end = description.index(b"\0", offset)
            assert description[offset:end] == name, (sql, description)
            assert struct.unpack_from("!I", description, end + 7)[0] == 23, (sql, description)
            offset = end + 19

    def check_empty_union_and_cte_projection():
        for operator in ("UNION DISTINCT", "UNION ALL"):
            for anchor_filter, expected in (("WHERE FALSE", []), ("", [["1"], ["2"], ["3"]])):
                sql = (
                    f"WITH RECURSIVE r(step_number) AS (SELECT 1::BIGINT {anchor_filter} "
                    f"{operator} SELECT step_number+1 FROM r WHERE step_number<3) "
                    "SELECT step_number FROM r ORDER BY step_number"
                )
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == expected and description, (sql, rows, errors)
                assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
                end = description.index(b"\0", 2)
                assert description[2:end] == b"step_number", (sql, description)
                assert struct.unpack_from("!I", description, end + 7)[0] == 20, (sql, description)
        for sql in (
            "SELECT v.k FROM (SELECT id FROM business.items WHERE id<0) AS v(k)",
            *(
                f"WITH empty_cte(k) AS {modifier}(SELECT id FROM business.items WHERE id<0) SELECT k FROM empty_cte"
                for modifier in ("", "MATERIALIZED ", "NOT MATERIALIZED ")
            ),
        ):
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description, (sql, rows, errors)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            end = description.index(b"\0", 2)
            assert description[2:end] == b"k", (sql, description)
            assert struct.unpack_from("!I", description, end + 7)[0] == 23, (sql, description)

    def check_expanded_projection_metadata():
        sources = (
            ("(SELECT id,label FROM business.items WHERE id<0) AS v(item_key)", (b"item_key", b"label"), []),
            ("(SELECT id,label FROM business.items WHERE id=1) AS v(item_key)", (b"item_key", b"label"), [["1", "你好"]]),
            ("(VALUES (1,NULL::TEXT)) AS v", (b"column1", b"column2"), [["1", None]]),
            ("(VALUES (1,NULL::TEXT)) AS v(item_key)", (b"item_key", b"column2"), [["1", None]]),
        )
        for projection in ("*", "v.*", "TRUE AS flag, *, 9::BIGINT AS tail",
                           "TRUE AS flag, v.*, 9::BIGINT AS tail", "*, *", "v.*, v.*"):
            for source, input_names, input_rows in sources:
                names = input_names
                oids = (23, 25)
                expected = input_rows
                if projection.startswith("TRUE"):
                    names = (b"flag", *names, b"tail")
                    oids = (16, *oids, 20)
                    expected = [["t", *row, "9"] for row in input_rows]
                elif projection in ("*, *", "v.*, v.*"):
                    names = names * 2
                    oids = oids * 2
                    expected = [row * 2 for row in input_rows]
                sql = f"SELECT {projection} FROM {source}"
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == expected and description, (sql, rows, errors)
                assert struct.unpack_from("!H", description)[0] == len(names), (sql, description)
                offset = 2
                for name, oid in zip(names, oids):
                    end = description.index(b"\0", offset)
                    assert description[offset:end] == name, (sql, description)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
                    offset = end + 19

    def check_timestamp_and_numeric_output_types():

        initial_zone = query("SHOW TimeZone")[0][0]
        query("SET TIME ZONE 'UTC'")
        for target, oid in (
            ("SMALLINT", 21), ("INTEGER", 23), ("REAL", 700), ("DOUBLE PRECISION", 701), ("TEXT", 25),
            ("pg_catalog.int2", 21), ("pg_catalog.int4", 23), ("pg_catalog.float4", 700),
            ("pg_catalog.float8", 701), ("pg_catalog.text", 25),
        ):
            for expression in (f"CAST(amount AS {target})", f"amount::{target}"):
                for key, expected in ((1, "1"), (0, None)):
                    sql = f"SELECT {expression} AS value FROM business.orders WHERE user_id={key}"
                    rows, errors, description, _ = client.query(sql)
                    assert not errors and rows == [[expected]] and description, (sql, rows, errors)
                    assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
                    end = description.index(b"\0", 2)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description, oid)
        projections = [
            *((f"SELECT {expression} FROM business.orders WHERE user_id=1", expected, oid)
              for expression, expected, oid in (
                  ("BOOLEAN 'true'", "t", 16),
                  ("SMALLINT '1'", "1", 21),
                  ("INTEGER '2'", "2", 23),
                  ("BIGINT '9007199254740993'", "9007199254740993", 20),
                  ("REAL '1.5'", "1.5", 700),
                  ("DOUBLE PRECISION '2.5'", "2.5", 701),
                  ("NUMERIC '1.25'", "1.25", 1700),
                  ("0b10_1010", "42", 23),
                  ("0o52", "42", 23),
                  ("0x2A", "42", 23),
                  ("1_000", "1000", 23),
                  ("2_147_483_648", "2147483648", 20),
                  ("1.25e1", "12.5", 1700),
                  (".125", "0.125", 1700),
                  ("TEXT '你好'", "你好", 25),
                  ("'it''s'::TEXT", "it's", 25),
                  (r"E'first\nsecond'::TEXT", "first\nsecond", 25),
                  (r"$text$it's \n$text$::TEXT", r"it's \n", 25),
                  (r"U&'\4F60\597D'::TEXT", "你好", 25),
                  ("U&'!4F60!597D' UESCAPE '!'::TEXT", "你好", 25),
                  ("DATE '2024-02-29'", "2024-02-29", 1082),
                  ("TIME '12:34:56.123456'", "12:34:56.123456", 1083),
                  ("TIMESTAMP '2024-02-29 12:34:56.123456'", "2024-02-29 12:34:56.123456", 1114),
                  ("TIMESTAMP WITH TIME ZONE '2024-03-01 00:00:00.123456+01'",
                   "2024-02-29 23:00:00.123456+00", 1184),
                  ("UUID '00000000-0000-0000-0000-000000000001'",
                   "00000000-0000-0000-0000-000000000001", 2950),
                  (r"BYTEA '\x00ff'", r"\x00ff", 17),
              )),
            ("SELECT user_id FROM business.orders WHERE user_id=1", "1", 20),
            ("SELECT CAST(user_id AS INTEGER) FROM business.orders WHERE user_id=1", "1", 23),
            ("SELECT CAST(user_id AS SMALLINT) FROM business.orders WHERE user_id=1", "1", 21),
            ("SELECT user_id=1 FROM business.orders WHERE user_id=1", "t", 16),
            ("SELECT label FROM business.items WHERE id=1", "你好", 25),
            *((f"SELECT id {spelling} {right} FROM business.items WHERE id=1", expected, 16)
              for operator, equal, greater, less in (
                  ("=", "t", "f", "f"), ("<>", "f", "t", "t"),
                  ("<", "f", "f", "t"), ("<=", "t", "f", "t"),
                  (">", "f", "t", "f"), (">=", "t", "t", "f"),
              )
              for spelling in (operator, f"OPERATOR(pg_catalog.{operator})")
              for right, expected in (("1", equal), ("0", greater), ("2", less), ("NULL::INTEGER", None))),
            *((f"SELECT CASE WHEN id=1 THEN {literal} END FROM business.items WHERE id={key}", expected, oid)
              for literal, value, oid in (
                  ("DATE '2000-02-29'", "2000-02-29", 1082),
                  ("TIME WITHOUT TIME ZONE '23:59:59.999999'", "23:59:59.999999", 1083),
                  ("TIMESTAMP WITHOUT TIME ZONE '1969-12-31 23:59:59.999999'",
                   "1969-12-31 23:59:59.999999", 1114),
                  ("TIMESTAMP WITH TIME ZONE '1970-01-01 00:59:59.999999+01'",
                   "1969-12-31 23:59:59.999999+00", 1184),
              )
              for key, expected in ((1, value), (0, None))),
            # At x=1 both natural and decimal logs return zero. Use a column
            # and non-unit arguments to distinguish the canonical providers.
            *((f"SELECT {qualifier}{log_name}({qualifier}{power_name}(10::DOUBLE PRECISION, "
               f"({exponent})::DOUBLE PRECISION)) FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for log_name, power_name in (("LOG", "POWER"), ("LOG10", "POW"))
              for exponent, expected in (("id+1", "2"), ("NULLIF(id,id)", None))),
            *((f"SELECT {qualifier}LOG(({base})::NUMERIC, ({value})::NUMERIC) "
               "FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for base, value, expected in (
                  ("id*100", "10000", "2"),
                  ("id*0.5", "2", "-1"),
                  ("id*100", "1", "0"),
                  ("NULLIF(id,id)", "10000", None),
                  ("id*100", "NULL", None),
              )),
            *((f"SELECT {qualifier}{function}(({base})::{input_type}, ({exponent})::{input_type}) "
               "FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for function in ("POWER", "POW")
              for input_type in ("NUMERIC", "DOUBLE PRECISION")
              for base, exponent, expected in (
                  ("id+3", "0.5", "2"),
                  ("-id-1", "3", "-8"),
                  ("id+1", "NULL", None),
                  ("NULLIF(id,id)", "2", None),
              )),
            *((f"SELECT {call} FROM business.items WHERE id=1", expected, oid)
              for input_type, oid, dividend, divisor, remainder in (
                  ("SMALLINT", 21, "-id-4", "3", "-2"),
                  ("INTEGER", 23, "-id-4", "3", "-2"),
                  ("BIGINT", 20, "-id-4", "3", "-2"),
                  ("NUMERIC(8,2)", 1700, "-id-0.75", "1.50", "-0.25"),
              )
              for left, right, expected in (
                  (f"({dividend})::{input_type}", f"{divisor}::{input_type}", remainder),
                  (f"({dividend})::{input_type}", f"NULL::{input_type}", None),
              )
              for call in (f"MOD({left},{right})", f"pg_catalog.MOD({left},{right})", f"{left} % {right}")),
            *((f"SELECT CAST({qualifier}{function}(({expression})::NUMERIC(8,3), "
               f"{precision}) AS NUMERIC(8,2)) FROM business.items WHERE id=1", expected, 1700)
              for qualifier in ("", "pg_catalog.")
              for function, positive, negative in (
                  ("ROUND", "1.26", "-1.26"), ("TRUNC", "1.25", "-1.25"),
              )
              for expression, precision, expected in (
                  ("id+0.256", "2", positive),
                  ("-id-0.256", "2", negative),
                  ("NULLIF(id,id)", "2", None),
                  ("id+0.256", "NULL::INTEGER", None),
              ) if function != "TRUNC" or precision != "NULL::INTEGER"),
            *((f"SELECT {qualifier}{function}(({expression})::DOUBLE PRECISION) "
               "FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for function, positive, negative in (
                  ("ROUND", "4", "-4"), ("TRUNC", "3", "-3"),
              )
              for expression, expected in (
                  ("id+2.5", positive), ("-id-2.5", negative), ("NULLIF(id,id)", None),
              )),
            *((f"SELECT {qualifier}{function}(({expression})::DOUBLE PRECISION) "
               "FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for function, positive, negative in (
                  ("FLOOR", "1", "-2"),
                  ("CEIL", "2", "-1"),
                  ("CEILING", "2", "-1"),
              )
              for expression, expected in (
                  ("id+0.25", positive), ("-id-0.25", negative), ("NULLIF(id,id)", None),
              )),
            *((f"SELECT {qualifier}ABS(({expression})::{input_type}) "
               "FROM business.items WHERE id=1", expected, oid)
              for qualifier in ("", "pg_catalog.")
              for input_type, oid in (
                  ("SMALLINT", 21), ("INTEGER", 23), ("BIGINT", 20),
                  ("REAL", 700), ("DOUBLE PRECISION", 701), ("NUMERIC(8,2)", 1700),
              )
              for expression, expected in (
                  ("-id-0.25", "1.25") if oid == 1700 else ("-id", "1"),
                  ("NULLIF(id,id)", None),
              )),
            *((f"SELECT CAST({qualifier}SIGN(({expression})::{input_type}) AS SMALLINT) "
               "FROM business.items WHERE id=1", expected, 21)
              for qualifier in ("", "pg_catalog.")
              for input_type in ("NUMERIC", "REAL", "DOUBLE PRECISION")
              for expression, expected in (
                  ("-id", "-1"), ("id-id", "0"), ("id", "1"), ("NULLIF(id,id)", None),
              )),
            *((f"SELECT {qualifier}{function}(({expression})::{input_type}) "
               "FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for function in ("LN", "LOG", "LOG10")
              for input_type in ("NUMERIC", "REAL", "DOUBLE PRECISION")
              for expression, expected in (("id", "0"), ("NULLIF(id,id)", None))),
            *((f"SELECT {qualifier}{function}(({expression})::{input_type}) "
               "FROM business.items WHERE id=1", expected, 701)
              for qualifier in ("", "pg_catalog.")
              for function, value_expression, expected_value in (
                  ("SQRT", "id", "1"),
                  ("CBRT", "-id", "-1"),
                  ("EXP", "id-id", "1"),
              )
              for input_type in ("NUMERIC", "REAL", "DOUBLE PRECISION")
              for expression, expected in ((value_expression, expected_value), ("NULLIF(id,id)", None))),
            *((f"SELECT {qualifier}{call} FROM business.items WHERE id=1", expected, oid)
              for qualifier in ("", "pg_catalog.")
              for call, expected, oid in (
                  ("STRPOS(label || '😀', '😀')", "3", 23),
                  ("STRPOS(label, 'x')", "0", 23),
                  ("STRPOS(label, NULL::TEXT)", None, 23),
                  ("REPLACE(label || '😀', '😀', '!')", "你好!", 25),
                  ("REPLACE(label, '好', '')", "你", 25),
                  ("REPLACE(label, '好', NULL::TEXT)", None, 25),
              )),
            *((f"SELECT POSITION({needle} IN {haystack})", expected, 23)
              for needle, haystack, expected in (
                  ("'你'::TEXT", "'文😀你'::TEXT", "3"),
                  ("''::TEXT", "'文😀你'::TEXT", "1"),
                  ("'好'::TEXT", "'文😀你'::TEXT", "0"),
                  ("NULL::TEXT", "'文😀你'::TEXT", None),
                  (r"'\xe4bda0'::BYTEA", r"'\xe69687f09f9880e4bda0'::BYTEA", "8"),
                  (r"'\x0012'::BYTEA", r"'\x00ff0012'::BYTEA", "3"),
                  (r"'\x'::BYTEA", r"'\x00ff0012'::BYTEA", "1"),
                  (r"'\x12'::BYTEA", "NULL::BYTEA", None),
              )),
            *((f"SELECT TRIM({arguments})", expected, 25)
              for arguments, expected in (
                  ("' 你😀 '", "你😀"),
                  ("FROM ' 你😀 '", "你😀"),
                  ("BOTH FROM ' 你😀 '", "你😀"),
                  ("LEADING FROM ' 你😀 '", "你😀 "),
                  ("TRAILING FROM ' 你😀 '", " 你😀"),
                  ("'😀' FROM '😀你😀'", "你"),
                  ("BOTH '😀' FROM '😀你😀'", "你"),
                  ("LEADING '😀' FROM '😀你😀'", "你😀"),
                  ("TRAILING '😀' FROM '😀你😀'", "😀你"),
                  ("BOTH NULL::TEXT FROM '😀你😀'", None),
                  ("BOTH '😀' FROM NULL::TEXT", None),
              )),
            *((f"SELECT {qualifier}{function}({arguments}) FROM business.items WHERE id=1", expected, 25)
              for qualifier in ("", "pg_catalog.")
              for function, space_trimmed, unicode_trimmed in (
                  ("BTRIM", "你好", "你好"),
                  ("LTRIM", "你好 ", "你好é😀"),
                  ("RTRIM", " 你好", "😀é你好"),
              )
              for arguments, expected in (
                  ("' ' || label || ' '", space_trimmed),
                  ("'😀é' || label || 'é😀', 'é😀'", unicode_trimmed),
                  ("label, NULL::TEXT", None),
              )),
            *((f"SELECT {qualifier}{call} FROM business.items WHERE id={key}", expected, 25)
              for qualifier in ("", "pg_catalog.")
              for call, key, expected in (
                  ("CONCAT_WS(label, 'a', NULL::TEXT, '', 'b')", 1, "a你好你好b"),
                  ("CONCAT_WS(label, 'a', NULL::TEXT, '', 'b')", 0, None),
                  ("CONCAT_WS('😀', NULLIF(label,label), NULL::TEXT)", 1, ""),
                  ("CONCAT_WS(label)", 1, ""),
                  ("CONCAT_WS(label)", 0, None),
                  ("CONCAT(label, label)", 0, ""),
                  ("CONCAT(UPPER(CHR((id+96)::INTEGER)), NULL::TEXT, label)", 1, "A你好"),
              )),
            *(((
                f"SELECT {qualifier}REPEAT('你😀'::TEXT, "
                f"CASE id WHEN 0 THEN 2 WHEN 1 THEN 0 WHEN 2 THEN -1 END) "
                f"FROM business.items WHERE id={key}"
            ), expected, 25)
              for qualifier in ("", "pg_catalog.")
              for key, expected in ((0, "你😀你😀"), (1, ""), (2, ""), (3, None))),
            *((f"SELECT {function}({source}, {length}, ''::TEXT)", expected, 25)
              for function in ("LPAD", "RPAD")
              for source, length, expected in (
                  ("'你😀'::TEXT", 4, "你😀"),
                  ("'你😀'::TEXT", 2, "你😀"),
                  ("'你😀'::TEXT", 1, "你"),
                  ("'你😀'::TEXT", 0, ""),
                  ("''::TEXT", 4, ""),
              )),
            *((f"SELECT {qualifier}{function}({arguments}) FROM business.items WHERE id=1", expected, 25)
              for qualifier in ("", "pg_catalog.")
              for function, space_pad, utf8_pad in (
                  ("LPAD", " 你好", "😀é😀你好"),
                  ("RPAD", "你好 ", "你好😀é😀"),
              )
              for arguments, expected in (
                  ("label, 3", space_pad),
                  ("label, 5, '😀é'", utf8_pad),
                  ("label, 1", "你"),
                  ("label, 3, NULL::TEXT", None),
              )),
            *((f"SELECT SUBSTRING('你好😀'::TEXT {arguments})", expected, 25)
              for arguments, expected in (
                  (", (-2147483648)::INTEGER", "你好😀"),
                  ("FROM (-2147483648)::INTEGER", "你好😀"),
                  (", 2147483647::INTEGER, 3", ""),
                  ("FROM 2147483647::INTEGER FOR 3", ""),
                  (", 2, 2147483647::INTEGER", "好😀"),
                  ("FROM 2 FOR 2147483647::INTEGER", "好😀"),
                  (", (-2147483648)::INTEGER, 2147483647::INTEGER", ""),
                  ("FROM (-2147483648)::INTEGER FOR 2147483647::INTEGER", ""),
              )),
            *((f"SELECT {qualifier}{function}(label || '😀', {length}) FROM business.items WHERE id=1", expected, 25)
              for qualifier in ("", "pg_catalog.")
              for function, one_character, trim_one in (
                  ("LEFT", "你", "你好"), ("RIGHT", "😀", "好😀"),
              )
              for length, expected in (
                  ("1", one_character),
                  ("-1", trim_one),
                  ("-3", ""),
                  ("0", ""),
                  ("(-2147483648)::INTEGER", ""),
                  ("2147483647::INTEGER", "你好😀"),
                  ("NULL::INTEGER", None),
              )),
            *((f"SELECT {qualifier}REVERSE({expression}) FROM business.items WHERE id=1", expected, 25)
              for qualifier in ("", "pg_catalog.")
              for expression, expected in (
                  ("'e' || CHR(769) || '😀' || label", "好你😀e" + chr(769)),
                  ("'é😀' || label", "好你😀é"),
              )),
            *((f"SELECT {qualifier}{function}({expression}) FROM business.items WHERE id={key}", expected, oid)
              for qualifier in ("", "pg_catalog.")
              for function, expression, key, expected, oid in (
                  ("ASCII", "'😀' || label", 1, "128512", 23),
                  ("ASCII", "SUBSTRING(label,1,0)", 1, "0", 23),
                  ("ASCII", "label", 0, None, 23),
                  ("CHR", "CASE WHEN id=1 THEN 128512 END", 1, "😀", 25),
                  ("CHR", "CASE WHEN id=1 THEN 128512 END", 0, None, 25),
              )),
            *((f"SELECT {qualifier}{function}({expression}) FROM business.items WHERE id={key}", expected, 25)
              for qualifier in ("", "pg_catalog.")
              for function, converted in (("LOWER", "a你好z😀"), ("UPPER", "A你好Z😀"))
              for expression, key, expected in (
                  ("'A' || label || 'z😀'", 1, converted),
                  ("SUBSTRING(label,1,0)", 1, ""),
                  ("label", 0, None),
              )),
            ("SELECT UPPER(CHR((id+96)::INTEGER)) || NULL::TEXT || label FROM business.items WHERE id=1", None, 25),
            ("SELECT ASCII(LOWER(CHR((id+64)::INTEGER))) FROM business.items WHERE id=1", "97", 23),
            *((f"SELECT {function}(CONCAT(NULL::TEXT, label, 'A')) FROM business.items WHERE id=1", expected, 23)
              for function, expected in (("LENGTH", "3"), ("CHAR_LENGTH", "3"), ("OCTET_LENGTH", "7"), ("BIT_LENGTH", "56"))),
            *((f"SELECT CAST({expression} AS INTEGER) FROM business.items WHERE id=1", "2026", 23)
              for expression in ("EXTRACT(YEAR FROM day)", "pg_catalog.extract('year', day)")),
            *((f"SELECT {function}(label) FROM business.items WHERE id={key}", expected, 23)
              for function, length in (
                  ("LENGTH", "2"), ("CHAR_LENGTH", "2"), ("OCTET_LENGTH", "6"), ("BIT_LENGTH", "48"),
              )
              for key, expected in ((1, length), (0, None))),
            *((f"SELECT {function}({expression}) FROM business.items WHERE id=1", expected, 23)
              for function, unicode_length in (
                  ("LENGTH", "3"), ("CHAR_LENGTH", "3"), ("OCTET_LENGTH", "10"), ("BIT_LENGTH", "80"),
              )
              for expression, expected in (("''::TEXT", "0"), ("label || '😀'", unicode_length))),
            *((
                f"SELECT {function}(CASE WHEN id=1 THEN {value} END) FROM business.items WHERE id={key}",
                expected, 23,
            )
              for function, nonempty_length in (("LENGTH", "2"), ("OCTET_LENGTH", "2"), ("BIT_LENGTH", "16"))
              for value, key, expected in (
                  (r"'\x00ff'::BYTEA", 1, nonempty_length),
                  (r"'\x'::BYTEA", 1, "0"),
                  (r"'\x00ff'::BYTEA", 0, None),
              )),
            ("SELECT label FROM business.items WHERE id=0", None, 25),
            *((f"SELECT {qualifier}{call} FROM business.items WHERE id=0", None, oid)
              for qualifier in ("", "pg_catalog.")
              for call, oid in (
                  ("LEFT(label, 1)", 25),
                  ("RIGHT(label, 1)", 25),
                  ("REVERSE(label)", 25),
                  ("STRPOS(label, '你')", 23),
                  ("REPLACE(label, '你', '!')", 25),
              )),
            *((f"SELECT (SELECT {projection} FROM business.items WHERE id={key})", value, oid)
              for expression, expected, oid in (
                  ("id", "1", 23), ("amount", "10", 20), ("label", "你好", 25),
                  ("active", "f", 16), ("day", "2026-10-23", 1082),
                  ("id::SMALLINT", "1", 21), ("id::REAL", "1", 700),
                  ("id::DOUBLE PRECISION", "1", 701),
                  ("(id+0.25)::NUMERIC(8,2)", "1.25", 1700),
                  ("TIME '12:34:56.123456'", "12:34:56.123456", 1083),
                  ("TIMESTAMP '2024-02-29 12:34:56.123456'", "2024-02-29 12:34:56.123456", 1114),
                  ("TIMESTAMPTZ '2024-03-01 00:00:00.123456+01'", "2024-02-29 23:00:00.123456+00", 1184),
                  ("'00000000-0000-0000-0000-000000000001'::UUID", "00000000-0000-0000-0000-000000000001", 2950),
                  (r"'\x00ff'::BYTEA", r"\x00ff", 17),
              )
              for projection, key, value in (
                  (expression, 1, expected), (expression, -1, None),
                  (f"CASE WHEN id=1 THEN {expression} END", 0, None),
              )),
            ("SELECT CAST(day AS TIMESTAMP) FROM business.items WHERE id=1", "2026-10-23 00:00:00", 1114),
            ("SELECT CAST(CASE WHEN amount IS NOT NULL THEN TIMESTAMP '2024-02-29 12:34:56' END AS DATE) "
             "FROM business.orders WHERE user_id=1", "2024-02-29", 1082),
            ("SELECT CAST(amount AS TEXT) FROM business.orders WHERE user_id=2", "2", 25),
            ("SELECT CAST(amount AS TEXT) FROM business.orders WHERE user_id=0", None, 25),
            ("SELECT CASE user_id WHEN 1 THEN 1::SMALLINT ELSE 2::BIGINT END "
             "FROM business.orders WHERE user_id=1", "1", 20),
            ("SELECT CASE WHEN user_id=1 THEN 1::REAL ELSE 2::DOUBLE PRECISION END "
             "FROM business.orders WHERE user_id=1", "1", 701),
            ("SELECT CASE WHEN user_id=1 THEN 1.25::NUMERIC(12,2) ELSE 2::INTEGER END "
             "FROM business.orders WHERE user_id=1", "1.25", 1700),
            ("SELECT CASE user_id WHEN 2 THEN DATE '2024-02-29' END "
             "FROM business.orders WHERE user_id=1", None, 1082),
            ("SELECT COALESCE(amount::SMALLINT,9007199254740993::BIGINT) "
             "FROM business.orders WHERE user_id=0", "9007199254740993", 20),
            ("SELECT COALESCE(amount::SMALLINT,9007199254740993::BIGINT) "
             "FROM business.orders WHERE user_id=1", "1", 20),
            ("SELECT COALESCE(amount::REAL,2.5::DOUBLE PRECISION) "
             "FROM business.orders WHERE user_id=0", "2.5", 701),
            ("SELECT COALESCE(CASE WHEN amount IS NOT NULL THEN DATE '2024-02-29' END,NULL::DATE) "
             "FROM business.orders WHERE user_id=0", None, 1082),
            ("SELECT NULLIF(amount::SMALLINT,1::SMALLINT) FROM business.orders WHERE user_id=1", None, 21),
            ("SELECT NULLIF(amount::SMALLINT,1::SMALLINT) FROM business.orders WHERE user_id=2", "2", 21),
        ]
        for sql, expected, oid in projections:
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [[expected]], (sql, rows, errors)
            assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description, oid)
        for qualifier in ("", "pg_catalog."):
            check_null_trunc_precision(
                client, f"SELECT CAST({qualifier}TRUNC((id+0.256)::NUMERIC(8,3), NULL::INTEGER) "
                        "AS NUMERIC(8,2)) FROM business.items WHERE id=1",
            )
        query("SET TIME ZONE " + literal(initial_zone))

    def check_decimal_scalar_subqueries():
        for predicate, expected in (("id=1", "1.2500"), ("id<0", None)):
            sql = (f"SELECT CAST((SELECT (id+0.25)::NUMERIC(8,2) FROM business.items WHERE {predicate}) "
                   "AS NUMERIC(12,4))")
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [[expected]] and description, (
                sql, rows, errors,
            )
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == 1700, (sql, description)
            assert struct.unpack_from("!i", description, field + 12)[0] == (12 << 16) + 8, (sql, description)

    def check_temporal_case_outputs():
        for expression, expected, oid in (
            (
                "(CASE user_id WHEN 1 THEN DATE '1969-12-31' WHEN 2 THEN DATE '1970-01-01' END)::TIMESTAMP",
                [[None], ["1969-12-31 00:00:00"], ["1970-01-01 00:00:00"]], 1114,
            ),
            (
                "(CASE user_id WHEN 1 THEN TIMESTAMP '1969-12-31 23:59:59.999999' "
                "WHEN 2 THEN TIMESTAMP '1970-01-01 00:00:00' END)::DATE",
                [[None], ["1969-12-31"], ["1970-01-01"]], 1082,
            ),
            (
                "CAST(CASE user_id WHEN 1 THEN DATE '2000-02-29' WHEN 2 THEN DATE '2000-03-01' END "
                "AS TIMESTAMP WITHOUT TIME ZONE)",
                [[None], ["2000-02-29 00:00:00"], ["2000-03-01 00:00:00"]], 1114,
            ),
            (
                "CAST(CASE user_id WHEN 1 THEN TIMESTAMP '2000-02-29 23:59:59.999999' "
                "WHEN 2 THEN TIMESTAMP '2000-03-01 00:00:00' END AS DATE)",
                [[None], ["2000-02-29"], ["2000-03-01"]], 1082,
            ),
        ):
            sql = f"SELECT {expression} FROM business.orders WHERE user_id<3 ORDER BY user_id"
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == expected, (sql, rows, errors, expected)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)

    def check_typed_text_date_conversion():
        for source, target, expected_rows, oid in (
            ("'2024-02-29'", "DATE", [[None], ["2024-02-29"]], 1082),
            ("'2000-02-29'", "DATE", [[None], ["2000-02-29"]], 1082),
            ("'1969-12-31'", "DATE", [[None], ["1969-12-31"]], 1082),
            ("'-12'", "SMALLINT", [[None], ["-12"]], 21),
            ("'-12'", "INTEGER", [[None], ["-12"]], 23),
            ("'-12'", "BIGINT", [[None], ["-12"]], 20),
        ):
            sql = (f"SELECT CAST(CASE WHEN label IS NOT NULL THEN {source}::TEXT END AS {target}) "
                   "FROM business.items WHERE id<2 ORDER BY id")
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == expected_rows, (sql, rows, errors, expected_rows)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description, oid)

    def check_bigint_to_text_exactness():
        bigint_values = (
            "(VALUES (1,'-9223372036854775808'::BIGINT),(2,-1::BIGINT),"
            "(3,0::BIGINT),(4,9223372036854775807::BIGINT),(5,NULL)) AS v(id,x)"
        )
        for expression in ("CAST(x AS TEXT)", "x::TEXT"):
            sql = f"SELECT {expression} FROM {bigint_values} ORDER BY id"
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [
                ["-9223372036854775808"], ["-1"], ["0"], ["9223372036854775807"], [None],
            ], (sql, rows, errors)
            end = description.index(b"\0", 2)
            assert struct.unpack_from("!I", description, end + 7)[0] == 25, (sql, description)

    def check_integer_boundary_casts():
        integer_bounds = (("SMALLINT", 21, 16), ("INTEGER", 23, 32), ("BIGINT", 20, 64))
        for target, oid, bits in integer_bounds:
            minimum, maximum = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
            sql = (f"SELECT CAST(CASE user_id WHEN 1 THEN '{minimum}'::TEXT "
                   f"WHEN 2 THEN '{maximum}'::TEXT END AS {target}) "
                   "FROM business.orders WHERE user_id<3 ORDER BY user_id")
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [[None], [str(minimum)], [str(maximum)]], (sql, rows, errors)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)

            query(f"PREPARE parsed_integer(text) AS SELECT $1::{target} FROM business.orders WHERE user_id=1")
            try:
                for argument, expected in (
                    (f"'{minimum}'", str(minimum)),
                    ("' +00012 '", "12"),
                    ("' -00012 '", "-12"),
                    ("' -0 '", "0"),
                    ("NULL", None),
                ):
                    sql = f"EXECUTE parsed_integer({argument})"
                    rows, errors, description, _ = client.query(sql)
                    assert not errors and rows == [[expected]] and description, (sql, rows, errors)
                    field = description.index(b"\0", 2) + 1
                    assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)
                for invalid in ("invalid_integer", "", "   ", str(minimum - 1), str(maximum + 1)):
                    sql = f"EXECUTE parsed_integer('{invalid}')"
                    tags = []
                    rows, errors, _, _ = client.query(sql, command_tags=tags)
                    assert not rows and errors and not tags, (target, sql, rows, errors, tags)
                assert query(f"EXECUTE parsed_integer('{maximum}')") == [[str(maximum)]], target
            finally:
                query("DEALLOCATE parsed_integer")

        for source, target, bits, oid in (
            ("SMALLINT", "INTEGER", 16, 23),
            ("SMALLINT", "BIGINT", 16, 20),
            ("INTEGER", "BIGINT", 32, 20),
        ):
            minimum, maximum = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
            sql = (
                f"SELECT CAST(CAST(CASE user_id WHEN 1 THEN {minimum} "
                f"WHEN 2 THEN {maximum} END AS {source}) AS {target}) "
                "FROM business.orders WHERE user_id<3 ORDER BY user_id"
            )
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [[None], [str(minimum)], [str(maximum)]], (sql, rows, errors)
            field = description.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)

        for source, target, bits, oid in (
            ("INTEGER", "SMALLINT", 16, 21),
            ("BIGINT", "SMALLINT", 16, 21),
            ("BIGINT", "INTEGER", 32, 23),
        ):
            minimum, maximum = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
            query(
                f"PREPARE narrowed_integer({source}) AS "
                f"SELECT CAST($1 AS {target}) FROM business.orders WHERE user_id=1"
            )
            try:
                for value in (minimum - 1, maximum + 1):
                    sql = f"EXECUTE narrowed_integer({value})"
                    tags = []
                    rows, errors, _, _ = client.query(sql, command_tags=tags)
                    assert not rows and errors and not tags, (source, target, sql, rows, errors, tags)
                for argument, expected in ((minimum, str(minimum)), (maximum, str(maximum)), ("NULL", None)):
                    sql = f"EXECUTE narrowed_integer({argument})"
                    rows, errors, description, _ = client.query(sql)
                    assert not errors and rows == [[expected]], (source, target, sql, rows, errors)
                    end = description.index(b"\0", 2)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
            finally:
                query("DEALLOCATE narrowed_integer")

    def check_floating_and_numeric_to_integers():
        for source in ("NUMERIC(4,2)", "REAL", "DOUBLE PRECISION"):
            for target, oid in (("SMALLINT", 21), ("INTEGER", 23), ("BIGINT", 20)):
                value = (
                    "CASE user_id WHEN 1 THEN 1.49 WHEN 2 THEN 1.51 "
                    "WHEN 3 THEN -1.49 WHEN 4 THEN -1.51 END"
                )
                sql = (
                    f"SELECT CAST(CAST({value} AS {source}) AS {target}) "
                    "FROM business.orders WHERE user_id<5 ORDER BY user_id"
                )
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [[None], ["1"], ["2"], ["-1"], ["-2"]], (sql, rows, errors)
                field = description.index(b"\0", 2) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)

    def check_typed_non_numeric_values():
        for kind, literal, expected, oid in (
            ("BOOLEAN", "FALSE", "f", 16),
            ("TEXT", "'你好'", "你好", 25),
            ("BYTEA", "'\\x00ff'", "\\x00ff", 17),
            ("UUID", "'00112233-4455-6677-8899-aabbccddeeff'", "00112233-4455-6677-8899-aabbccddeeff", 2950),
            ("DATE", "'2024-02-29'", "2024-02-29", 1082),
            ("TIME", "'23:59:59.123456'", "23:59:59.123456", 1083),
            ("TIMESTAMP", "'2024-02-29 12:34:56.123456'", "2024-02-29 12:34:56.123456", 1114),
            ("TIMESTAMPTZ", "'2024-02-29 18:04:56.123456+05:30'", "2024-02-29 12:34:56.123456+00:00", 1184),
        ):
            query(
                f"PREPARE identity_cast({kind}) AS SELECT CAST($1 AS {kind}) "
                "FROM business.orders WHERE user_id=1"
            )
            try:
                for argument, value in ((literal, expected), ("NULL", None)):
                    sql = f"EXECUTE identity_cast({argument})"
                    rows, errors, description, _ = client.query(sql)
                    assert not errors and len(rows) == 1 and len(rows[0]) == 1, (kind, sql, rows, errors)
                    actual = rows[0][0]
                    if oid == 1184 and value is not None:
                        assert datetime.fromisoformat(actual) == datetime.fromisoformat(value), (kind, actual)
                    else:
                        assert actual == value, (kind, sql, actual, value)
                    field = description.index(b"\0", 2) + 1
                    assert struct.unpack_from("!I", description, field + 6)[0] == oid, (kind, sql, description)
            finally:
                query("DEALLOCATE identity_cast")

    def check_numeric_conversion_matrix():
        numeric_types = {
            "SMALLINT": 21,
            "INTEGER": 23,
            "BIGINT": 20,
            "NUMERIC(12,2)": 1700,
            "REAL": 700,
            "DOUBLE PRECISION": 701,
        }
        type_ids = {
            'SMALLINT': 'smallint',
            'INTEGER': 'integer',
            'BIGINT': 'bigint',
            'NUMERIC(12,2)': 'numeric',
            'REAL': 'real',
            'DOUBLE PRECISION': 'double',
        }
        for source_type in numeric_types:
            for target_type, oid in numeric_types.items():
                case_id = type_ids[source_type]+'_to_'+type_ids[target_type]
                if subcase not in (None, 'numeric_conversion_matrix', case_id):
                    continue
                sql = (f"SELECT CAST(CAST(amount AS {source_type}) AS {target_type}) "
                       "FROM business.orders WHERE user_id IN (0,2) ORDER BY user_id")
                rows, errors, description, _ = client.query(sql)
                assert not errors and len(rows) == 2 and rows[0] == [None], (sql, rows, errors)
                assert len(rows[1]) == 1 and rows[1][0] is not None and Decimal(rows[1][0]) == 2, (sql, rows)
                assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
                field = description.index(b"\0", 2) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description, oid)
                if target_type == "NUMERIC(12,2)":
                    assert struct.unpack_from("!i", description, field + 12)[0] == (12 << 16) + 6, (sql, description)

        for case_id, (value, source_type, target_type, oid) in (
            ('bigint_above_float_exact_limit_to_numeric', ("9007199254740993", "BIGINT", "NUMERIC(38,6)", 1700)),
            ('bigint_min_to_numeric', ("-9223372036854775808", "BIGINT", "NUMERIC(38,6)", 1700)),
            ('numeric_above_float_exact_limit_to_bigint', ("9007199254740993", "NUMERIC(38,6)", "BIGINT", 20)),
            ('numeric_to_bigint_max', ("9223372036854775807", "NUMERIC(38,6)", "BIGINT", 20)),
            ('bigint_above_float_exact_limit_to_text', ("9007199254740993", "BIGINT", "TEXT", 25)),
        ):
            if subcase not in (None, 'numeric_conversion_matrix', case_id):
                continue
            sql = (f"SELECT CAST(CASE WHEN amount IS NOT NULL THEN '{value}'::{source_type} END AS {target_type}) "
                   "FROM business.orders WHERE user_id<2 ORDER BY user_id")
            rows, errors, description, _ = client.query(sql)
            assert not errors and len(rows) == 2 and rows[0] == [None], (sql, rows, errors)
            expected = value + ".000000" if oid == 1700 else value
            assert rows[1] == [expected], (sql, rows, expected)
            field = description.index(b'\0', 2) + 1
            assert struct.unpack_from("!I", description, field + 6)[0] == oid, (sql, description)
            if oid == 1700:
                assert struct.unpack_from("!i", description, field + 12)[0] == (38 << 16) + 10, (sql, description)

    def check_decimal_scale_aliases():
        value = "CASE user_id WHEN 1 THEN 2.5::NUMERIC(4,1) WHEN 2 THEN -2.5::NUMERIC(4,1) END"
        for declaration in ("NUMERIC(12)", "DECIMAL(12,0)", "DEC(12,0)"):
            for expression in (f"CAST({value} AS {declaration})", f"({value})::{declaration}"):
                sql = f"SELECT {expression} FROM business.orders WHERE user_id<3 ORDER BY user_id"
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [[None], ["3"], ["-3"]], (sql, rows, errors)
                field = description.index(b'\0', 2) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == 1700, (sql, description)
                assert struct.unpack_from("!i", description, field + 12)[0] == (12 << 16) + 4, (sql, description)

    def check_numeric_maximum_scale():
        high_scale = (
            "SELECT CAST(CASE user_id WHEN 1 THEN 0.125::NUMERIC(4,3) "
            "WHEN 2 THEN -0.125::NUMERIC(4,3) END AS NUMERIC(38,38)) "
            "FROM business.orders WHERE user_id<3 ORDER BY user_id"
        )
        exact_value = "0.125" + "0" * 35
        rows, errors, description, _ = client.query(high_scale)
        assert not errors and rows == [[None], [exact_value], ["-" + exact_value]], (high_scale, rows, errors)
        field = description.index(b'\0', 2) + 1
        assert struct.unpack_from("!I", description, field + 6)[0] == 1700, description
        assert struct.unpack_from("!i", description, field + 12)[0] == (38 << 16) + 42, description

    def check_narrow_numeric_rounding():
        narrow_decimal = (
            "SELECT CAST(CASE user_id WHEN 1 THEN 2.255::NUMERIC(5,3) "
            "WHEN 2 THEN -2.255::NUMERIC(5,3) WHEN 3 THEN 9.994::NUMERIC(5,3) "
            "END AS NUMERIC(3,2)) FROM business.orders WHERE user_id<4 ORDER BY user_id"
        )
        rows, errors, description, _ = client.query(narrow_decimal)
        assert not errors and rows == [[None], ["2.26"], ["-2.26"], ["9.99"]], (narrow_decimal, rows, errors)
        field = description.index(b'\0', 2) + 1
        assert struct.unpack_from("!I", description, field + 6)[0] == 1700, description
        assert struct.unpack_from("!i", description, field + 12)[0] == (3 << 16) + 6, description

    def check_prepared_numeric_limit():
        query("PREPARE narrow_numeric(numeric) AS "
              "SELECT CAST($1 AS NUMERIC(3,2)) FROM business.orders WHERE user_id=1")
        try:
            for argument in ("9.995", "-9.995"):
                sql = f"EXECUTE narrow_numeric({argument})"
                rows, errors, _, _ = client.query(sql)
                assert not rows and errors, (sql, rows, errors)
            for argument, expected in (
                ("NULL", None), ("0", "0.00"), ("0.005", "0.01"), ("-0.005", "-0.01"),
                ("9.994", "9.99"), ("-9.994", "-9.99"),
            ):
                sql = f"EXECUTE narrow_numeric({argument})"
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [[expected]] and description, (sql, rows, errors)
                field = description.index(b"\0", 2) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == 1700, (sql, description)
                assert struct.unpack_from("!i", description, field + 12)[0] == (3 << 16) + 6, (sql, description)
        finally:
            query("DEALLOCATE narrow_numeric")

    def check_varchar_cast_admission():
        for target in ("VARCHAR", "CHARACTER VARYING"):
            sql = f"SELECT CAST(user_id AS {target}) FROM business.orders WHERE user_id=1"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
            assert not rows and description is None and tags == [], (sql, rows, description, tags)
        assert query("SELECT CAST(user_id AS TEXT) FROM business.orders WHERE user_id=1") == [["1"]]

    def check_conversion_error_diagnostics():
        integer_bounds = (("SMALLINT", 21, 16), ("INTEGER", 23, 32), ("BIGINT", 20, 64))
        for case_id, (expression, diagnostics) in zip(CONVERSION_ERROR_CASES, (
            ("CAST(label AS INTEGER)", ("could not convert", "could not cast", "conversion error")),
            ("CAST(label AS DATE)", ("invalid date", "could not convert", "conversion error")),
            *((f"CAST(CASE WHEN label IS NOT NULL THEN '{value}'::TEXT END AS DATE)",
               ("invalid date", "date field value out of range", "could not convert", "conversion error"))
              for value in ("1900-02-29", "2024-04-31", "2024-13-01")),
            *((f"CAST(CASE WHEN label IS NOT NULL THEN '{value}'::TEXT END AS {target})",
               ("out of range", "could not convert", "could not cast", "conversion error"))
              for target, _, bits in integer_bounds
              for value in (-(1 << (bits - 1)) - 1, 1 << (bits - 1))),
            ("CAST(CASE WHEN label IS NOT NULL THEN 9.995::NUMERIC(5,3) END AS NUMERIC(3,2))",
             ("out of range", "could not cast", "overflow", "conversion error")),
        ), strict=True):
            if subcase not in (None, 'conversion_error_diagnostics', case_id):
                continue
            sql = f"SELECT {expression} FROM business.items WHERE id=1"
            rows, errors, _, _ = client.query(sql)
            assert not rows and errors, (sql, rows, errors)
            message = errors[0]["M"].lower()
            assert any(diagnostic in message for diagnostic in diagnostics), (sql, errors)
            assert query(f"SELECT {expression} FROM business.items WHERE id=0") == [[None]], sql

    def check_prepared_date_conversion():
        query("PREPARE parsed_date(text) AS SELECT $1::DATE FROM business.items WHERE id=1")
        try:
            for argument, expected in (("'2000-02-29'", "2000-02-29"), ("NULL", None)):
                sql = f"EXECUTE parsed_date({argument})"
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [[expected]] and description, (sql, rows, errors)
                field = description.index(b'\0', 2) + 1
                assert struct.unpack_from("!I", description, field + 6)[0] == 1082, description
            rows, errors, _, _ = client.query("EXECUTE parsed_date('2100-02-29')")
            assert not rows and errors, (rows, errors)
            assert query("EXECUTE parsed_date('2100-03-01')") == [["2100-03-01"]]
        finally:
            query("DEALLOCATE parsed_date")

    def check_derived_sum_description():

        derived_sum = (
            "SELECT s.total FROM (SELECT sum(amount) AS total FROM business.orders) s "
            "ORDER BY s.total"
        )
        expected = db.execute("SELECT sum(amount) FROM read_parquet(" + literal(file) + ")").fetchone()[0]
        statement = b"derived_sum_type"
        client.socket.sendall(
            packet(b"P", statement + b"\0" + derived_sum.encode() + b"\0" + struct.pack("!H", 0))
            + packet(b"D", b"S" + statement + b"\0")
            + packet(b"S")
        )
        _, errors, prepared_description, _ = client.read_until(b"Z")
        assert not errors and prepared_description, errors
        rows, errors, description, _ = client.query(derived_sum)
        assert not errors and rows == [[str(expected)]], (rows, errors)
        for metadata in (prepared_description, description):
            field = metadata.index(b"\0", 2) + 1
            assert struct.unpack_from("!I", metadata, field + 6)[0] == 1700
            assert struct.unpack_from("!i", metadata, field + 12)[0] == (38 << 16) + 4
        print("PASS derived integer SUM with PG NUMERIC(38,0) output", flush=True)

    def check_text_binary_and_mixed_typed_parameters():
        import datetime as native_datetime
        import uuid as native_uuid
        native_type_oids=[1082,2950,17,1083,1114,1184,700,701,1700,20]
        native_types_sql='SELECT $1::DATE AS d,$2::UUID AS u,$3::BYTEA AS b,$4::TIME AS t,$5::TIMESTAMP AS ts,$6::TIMESTAMPTZ AS tz,$7::REAL AS f,$8::DOUBLE PRECISION AS x,CAST($9 AS NUMERIC(18,4)) AS n FROM business.orders WHERE user_id=1 AND user_id=$10'
        native_type_cases=[
            (native_datetime.date(2024,2,29),native_uuid.UUID('00112233-4455-6677-8899-aabbccddeeff'),b'\x00\xff\\A',native_datetime.time(23,59,59,123456),native_datetime.datetime(2024,2,29,12,34,56,123456),native_datetime.datetime.fromisoformat('2024-02-29T18:04:56.123456+05:30'),1.25,-2.5,Decimal('12345.6789'),1),
            (native_datetime.date(1999,12,31),native_uuid.UUID('ffffffff-0000-1111-2222-333333333333'),b'',native_datetime.time(0,0,0,1),native_datetime.datetime(1999,12,31,23,59,59,999999),native_datetime.datetime.fromisoformat('1999-12-31T18:59:59.999999-05:00'),-0.5,0.125,Decimal('-0.0100'),1),
            (None,None,None,None,None,None,None,None,None,1),
            (native_datetime.date(2000,1,1),native_uuid.UUID(int=0),b'not-returned',native_datetime.time(),native_datetime.datetime(2000,1,1),native_datetime.datetime(2000,1,1,tzinfo=native_datetime.timezone.utc),0.0,0.0,Decimal('0.0000'),0)]
        def native_numeric_binary(value):
            spelling=format(abs(value),'f');whole,_,fraction=spelling.partition('.')
            scale=len(fraction);whole=whole.zfill((len(whole)+3)//4*4);fraction=fraction.ljust((len(fraction)+3)//4*4,'0')
            digits=[int(whole[i:i+4]) for i in range(0,len(whole),4)]+[int(fraction[i:i+4]) for i in range(0,len(fraction),4)]
            weight=len(whole)//4-1
            while digits and digits[0]==0:digits.pop(0);weight-=1
            while digits and digits[-1]==0:digits.pop()
            if not digits:weight=0
            return struct.pack('!hhhh',len(digits),weight,0x4000 if value<0 else 0,scale)+b''.join(struct.pack('!h',digit) for digit in digits)
        def native_type_input(value,oid,binary_input):
            if value is None:return None
            if not binary_input:
                return ('\\x'+value.hex() if oid==17 else str(value)).encode()
            if oid==1082:return struct.pack('!i',(value-native_datetime.date(2000,1,1)).days)
            if oid==2950:return value.bytes
            if oid==17:return value
            if oid==1083:return struct.pack('!q',((value.hour*60+value.minute)*60+value.second)*1000000+value.microsecond)
            if oid in [1114,1184]:
                if oid==1184:value=value.astimezone(native_datetime.timezone.utc).replace(tzinfo=None)
                delta=value-native_datetime.datetime(2000,1,1)
                return struct.pack('!q',(delta.days*86400+delta.seconds)*1000000+delta.microseconds)
            if oid==700:return struct.pack('!f',value)
            if oid==701:return struct.pack('!d',value)
            if oid==1700:return native_numeric_binary(value)
            return struct.pack('!q',value)
        def native_type_row(row,oracle=False):
            result=[]
            for value,oid in zip(row,native_type_oids):
                if value is None:result.append(None);continue
                if oid==1082:value=native_datetime.date.fromisoformat(str(value))
                elif oid==2950:value=native_uuid.UUID(str(value))
                elif oid==17:value=bytes.fromhex(value[2:]) if isinstance(value,str) else bytes(value)
                elif oid==1083:value=native_datetime.time.fromisoformat(str(value))
                elif oid in [1114,1184]:
                    value=native_datetime.datetime.fromisoformat(str(value))
                    if oid==1184:
                        if oracle:
                            assert value.tzinfo is None,('oracle UTC projection is not naive',value)
                            value=value.replace(tzinfo=native_datetime.timezone.utc)
                        else:
                            assert value.tzinfo is not None,('PG TIMESTAMPTZ lost its UTC offset',value)
                            value=value.astimezone(native_datetime.timezone.utc)
                elif oid in [700,701]:value=float(value)
                elif oid==1700:value=Decimal(str(value))
                result.append(value)
            return tuple(result)
        # Avoid Python-wrapper timezone dependencies: SQL resolves the instant,
        # then returns its UTC wall time as TIMESTAMP. PG remains TIMESTAMPTZ.
        native_types_oracle=native_types_sql.replace('business.orders',"read_parquet("+literal(file)+")").replace("$6::TIMESTAMPTZ AS tz","($6::TIMESTAMPTZ AT TIME ZONE 'UTC') AS tz")
        def native_type_expected(values):
            parameters=list(values)
            if parameters[5] is not None:parameters[5]=parameters[5].isoformat()
            return [native_type_row(row,oracle=True) for row in db.execute(native_types_oracle,parameters).fetchall()]
        native_types_statement=b'native_public_types'
        parse=native_types_statement+b'\0'+native_types_sql.encode()+b'\0'+struct.pack('!H',len(native_type_oids))+b''.join(struct.pack('!I',oid) for oid in native_type_oids)
        client.socket.sendall(packet(b'P',parse)+packet(b'D',b'S'+native_types_statement+b'\0')+packet(b'S'))
        _,errors,native_types_desc,_=client.read_until(b'Z');assert not errors and native_types_desc,errors
        descriptor_oids=[];at=2
        for _ in range(struct.unpack_from('!H',native_types_desc)[0]):
            at=native_types_desc.index(b'\0',at)+1;descriptor_oids.append(struct.unpack_from('!I',native_types_desc,at+6)[0]);at+=18
        assert descriptor_oids==native_type_oids[:-1],descriptor_oids
        for zone,cache_mode in [('UTC','force_generic_plan'),('Asia/Kolkata','force_custom_plan')]:
            query('SET plan_cache_mode='+cache_mode+'; SET TIME ZONE '+literal(zone))
            for number,values in enumerate(native_type_cases):
                native_types_expected=native_type_expected(values)
                for binary_input in [False,True]:
                    portal=('native_public_'+zone.replace('/','_')+'_'+str(number)+'_'+str(binary_input)).encode()
                    bind=portal+b'\0'+native_types_statement+b'\0'+struct.pack('!HHH',1,int(binary_input),len(values))
                    for value,oid in zip(values,native_type_oids):
                        raw=native_type_input(value,oid,binary_input);bind+=struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')
                    bind+=struct.pack('!H',0)
                    client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                    actual,errors,portal_desc,_=client.read_until(b'Z')
                    assert not errors and portal_desc==native_types_desc and [native_type_row(row) for row in actual]==native_types_expected,(zone,number,binary_input,errors,actual,native_types_expected)
                    client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
        query("SET plan_cache_mode=auto; SET TIME ZONE 'UTC'")
        for number,values in enumerate(native_type_cases[:3]):
            body=native_types_sql
            for index in range(len(values),0,-1):
                value=values[index-1];oid=native_type_oids[index-1]
                spelling='NULL' if value is None else literal('\\x'+value.hex() if oid==17 else str(value))
                body=body.replace('$'+str(index),spelling)
            rows=query(body)
            native_types_expected=native_type_expected(values)
            assert [native_type_row(row) for row in rows]==native_types_expected,(number,rows,native_types_expected)

    checks = {
        'bound_type_metadata': check_bound_type_metadata,
        'set_result_metadata': check_set_result_metadata,
        'scalar_constants': check_scalar_constants,
        'dynamic_and_literal_type_mapping': check_dynamic_and_literal_type_mapping,
        'unsupported_text_casts': check_unsupported_text_casts,
        'temporal_cast_admission': check_temporal_cast_admission,
        'column_cast_admission': check_column_cast_admission,
        'conditional_type_errors': check_conditional_type_errors,
        'widened_case_types': check_widened_case_types,
        'widened_conditional_values': check_widened_conditional_values,
        'requires_boolean_predicate': check_requires_boolean_predicate,
        'join_condition_requires_boolean': check_join_condition_requires_boolean,
        'cross_and_natural_restrictions': check_cross_and_natural_restrictions,
        'bound_using_joins': check_bound_using_joins,
        'natural_join_shapes': check_natural_join_shapes,
        'join_output_name_resolution': check_join_output_name_resolution,
        'values_join_constant_false': check_values_join_constant_false,
        'join_empty_inputs': check_join_empty_inputs,
        'grouping_aliases': check_grouping_aliases,
        'grouping_ordinals_and_duplicate_keys': check_grouping_ordinals_and_duplicate_keys,
        'sort_ordinals': check_sort_ordinals,
        'ambiguous_sort_aliases': check_ambiguous_sort_aliases,
        'distinct_and_distinct_on': check_distinct_and_distinct_on,
        'fetch_first_and_next': check_fetch_first_and_next,
        'foldable_pagination': check_foldable_pagination,
        'null_fetch_bounds': check_null_fetch_bounds,
        'large_limit_and_offset': check_large_limit_and_offset,
        'pagination_rejects_row_column': check_pagination_rejects_row_column,
        'star_source_visibility': check_star_source_visibility,
        'joined_projection': check_joined_projection,
        'values_type_and_width_errors': check_values_type_and_width_errors,
        'all_null_cte_types': check_all_null_cte_types,
        'using_key_type_compatibility': check_using_key_type_compatibility,
        'joined_relation_alias_visibility': check_joined_relation_alias_visibility,
        'empty_union_and_cte_projection': check_empty_union_and_cte_projection,
        'expanded_projection_metadata': check_expanded_projection_metadata,
        'timestamp_and_numeric_output_types': check_timestamp_and_numeric_output_types,
        'decimal_scalar_subqueries': check_decimal_scalar_subqueries,
        'temporal_case_outputs': check_temporal_case_outputs,
        'typed_text_date_conversion': check_typed_text_date_conversion,
        'bigint_to_text_exactness': check_bigint_to_text_exactness,
        'integer_boundary_casts': check_integer_boundary_casts,
        'floating_and_numeric_to_integers': check_floating_and_numeric_to_integers,
        'typed_non_numeric_values': check_typed_non_numeric_values,
        'numeric_conversion_matrix': check_numeric_conversion_matrix,
        'decimal_scale_aliases': check_decimal_scale_aliases,
        'numeric_maximum_scale': check_numeric_maximum_scale,
        'narrow_numeric_rounding': check_narrow_numeric_rounding,
        'prepared_numeric_limit': check_prepared_numeric_limit,
        'varchar_cast_admission': check_varchar_cast_admission,
        'conversion_error_diagnostics': check_conversion_error_diagnostics,
        'prepared_date_conversion': check_prepared_date_conversion,
        'derived_sum_description': check_derived_sum_description,
        'text_binary_and_mixed_typed_parameters': check_text_binary_and_mixed_typed_parameters,
    }
    if subcase is None:
        for check in checks.values():
            check()
    elif subcase in checks:
        checks[subcase]()
    elif subcase.startswith('set_'):
        check_basic_set_result_types(client, subcase)
    elif subcase in BOUND_TYPE_CASES:
        check_basic_bound_types(client, query, subcase)
    elif subcase in NUMERIC_CONVERSION_CASES:
        check_numeric_conversion_matrix()
    elif subcase in CONVERSION_ERROR_CASES:
        check_conversion_error_diagnostics()
    elif subcase in SCALAR_CONSTANT_CASES:
        check_scalar_constants()
    elif subcase in TABLE_MAPPING_CASES:
        check_dynamic_and_literal_type_mapping()
    else:
        raise ValueError(f'unknown native type subcase: {subcase}')
