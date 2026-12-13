"""Stable IDs and expected results for the Spark SQL Range E2E entry."""

RANGE_RESULTS = (
    ('constant_bound', 'SELECT * FROM RANGE(1 + 2)', ['0', '1', '2']),
    ('negative_step', 'SELECT r.n FROM RANGE(7, 0, -3, 2) AS r(n) ORDER BY n DESC', ['7', '4', '1']),
    ('empty_range', 'SELECT COUNT(*) FROM RANGE(2, 2)', ['0']),
    ('bigint_lower_bound', 'SELECT * FROM RANGE(-9223372036854775808L, -9223372036854775807L)',
     ['-9223372036854775808']),
    ('describe_type', 'DESCRIBE QUERY SELECT * FROM RANGE(1 + 2)', ['id\tbigint\t' + r'\N']),
)

RANGE_ERRORS = (
    ('zero_step', 'SELECT * FROM RANGE(1, 4, 0)', 'RANGE step cannot be zero'),
    ('zero_partitions', 'SELECT * FROM RANGE(1, 4, 1, 0)', 'RANGE partition count must be positive'),
    ('non_integer_argument', 'SELECT * FROM RANGE(1.5D)', 'RANGE requires constant integer arguments'),
)

RANGE_CASE_IDS = tuple(case[0] for case in (*RANGE_RESULTS, *RANGE_ERRORS))
