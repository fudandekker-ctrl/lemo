"""Independently selectable Spark SQL temporal, division and window contracts."""

import subprocess


TEMPORAL_CASES = {
    "spark_sql_temporal": (
        ('try_timestamp_inputs',
         ("SELECT TRY_TO_TIMESTAMP('2016-12-31 00:12:00') = TIMESTAMP '2016-12-31 00:12:00', "
          "TRY_TO_TIMESTAMP('2016-12-31 abc') IS NULL, TRY_TO_TIMESTAMP('2019-02-29') IS NULL, "
          "TYPEOF(TRY_TO_TIMESTAMP(NULL)), TRY_TO_TIMESTAMP(1) = TIMESTAMP '1970-01-01 00:00:01', "
          "TRY_TO_TIMESTAMP(-1L) = TIMESTAMP '1969-12-31 23:59:59', TRY_TO_TIMESTAMP('2020-02-29', "
          "'yyyy-MM-dd') = TIMESTAMP '2020-02-29', TRY_TO_TIMESTAMP('2020-2-29', 'yyyy-MM-dd') IS NULL, "
          "TRY_TO_TIMESTAMP('2019-02-29', 'yyyy-MM-dd') IS NULL, TRY_TO_TIMESTAMP('2020-02-29', NULL) IS "
          "NULL, TRY_TO_TIMESTAMP('12-31', 'MM-dd') = TIMESTAMP '1970-12-31', TRY_TO_TIMESTAMP('02-29', "
          "'MM-dd') IS NULL, TRY_TO_TIMESTAMP('2-28', 'MM-dd') IS NULL; SET "
          "spark.sql.timestampType=TIMESTAMP_NTZ; SELECT TYPEOF(TRY_TO_TIMESTAMP('2020-02-29')), "
          "TRY_TO_TIMESTAMP('2020-02-29') = TIMESTAMP_NTZ '2020-02-29 00:00:00'"),
         ['true\ttrue\ttrue\ttimestamp\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue',
          'spark.sql.timestampType\tTIMESTAMP_NTZ',
          'timestamp_ntz\ttrue'], None, False, False),
        ('date_timestamp_promotion',
         ("SELECT TIMESTAMP_NTZ '2022-01-01 00:00:00' = DATE '2022-01-01', TIMESTAMP_NTZ '2022-01-01 "
          "00:00:00' > DATE '2022-01-01', TIMESTAMP_NTZ '2022-01-01 00:00:00' < DATE '2022-01-01', DATE "
          "'2022-01-01' < TIMESTAMP_NTZ '2022-01-01 00:00:00.000001'; SELECT CASE WHEN TRUE THEN DATE "
          "'2022-01-01' ELSE TIMESTAMP_NTZ '2022-01-02 01:02:03' END; SELECT d FROM VALUES (DATE "
          "'2022-01-01'), (TIMESTAMP_NTZ '2022-01-02 01:02:03') AS t(d) ORDER BY d; SELECT d FROM (SELECT "
          "DATE '2022-01-01' AS d UNION ALL SELECT TIMESTAMP_NTZ '2022-01-02 01:02:03' AS d) AS t ORDER "
          'BY d'),
         ['true\tfalse\tfalse\ttrue',
          '2022-01-01 00:00:00',
          '2022-01-01 00:00:00',
          '2022-01-02 01:02:03',
          '2022-01-01 00:00:00',
          '2022-01-02 01:02:03'], None, False, False),
        ('date_literals',
         ("SELECT DATE '2024-2-29T12:00:00', DATE'0015', DATE ' +2000-2 ', DATE '2024-12-31' > DATE "
          "'2024-1-1'; DESC QUERY SELECT DATE '0001-1-1' AS d; SELECT date FROM (SELECT DATE '2023-6-2' "
          'AS date) t'),
         ['2024-02-29\t0015-01-01\t2000-02-01\ttrue', 'd\tdate\t\\N', '2023-06-02'], None, False, False),
        ('timestamp_literals',
         ("SELECT TIMESTAMP_NTZ '2016-12-31', TIMESTAMP_NTZ '2024-2-29T1:2:3.123456789', TIMESTAMP_NTZ "
          "'2024-2-29 1:2', CAST(NULL AS TIMESTAMP_NTZ); DESC QUERY SELECT TIMESTAMP_NTZ '2024-01-01' AS "
          't'),
         ['2016-12-31 00:00:00\t2024-02-29 01:02:03.123456\t2024-02-29 01:02:00\t\\N',
          't\ttimestamp_ntz\t\\N'], None, False, False),
        ('string_output',
         ("SELECT CAST(DATE '0015' AS STRING), CAST(TIMESTAMP_NTZ '2024-02-29T1:2:3.100000' AS STRING), "
          "CAST(TIMESTAMP_NTZ '1969-12-31 23:59:59.999999' AS DATE), CAST(DATE '2024-02-29' AS "
          "TIMESTAMP_NTZ), LENGTH(DATE '2024-2-29'), CAST(CAST(NULL AS TIMESTAMP_NTZ) AS STRING)"),
         ['0015-01-01\t2024-02-29 01:02:03.1\t1969-12-31\t2024-02-29 00:00:00\t10\t\\N'], None, False, False),
        ('string_casts',
         ("SELECT CAST('2020-2' AS DATE), CAST('1969-12-31T23:59:59.9999999' AS TIMESTAMP_NTZ), "
          "YEAR('1500-01-01'), WEEKDAY('1582-10-15 13:10:15'), CASE WHEN TRUE THEN DATE '2024' ELSE "
          "CAST('invalid' AS DATE) END"),
         ['2020-02-01\t1969-12-31 23:59:59.999999\t1500\t4\t2024-01-01'], None, False, False),
        ('extended_timestamp_years',
         ("SELECT TIMESTAMP_NTZ '-0001-03-18 16:00:00', TIMESTAMP_NTZ '0000', "
          "CAST('+99999-03-18T12:03:17' AS TIMESTAMP_NTZ)"),
         ['-0001-03-18 16:00:00\t0000-01-01 00:00:00\t+99999-03-18 12:03:17'], None, False, False),
        ('timestamp_offsets',
         ("SELECT TIMESTAMP '2024-01-01T00:15:00+01:00', TIMESTAMP_LTZ '2024-01-01T00:15:00Z', TIMESTAMP "
          "'-0001', TIMESTAMP '+99999-03-18T12:03:17'"),
         ['2023-12-31 23:15:00\t2024-01-01 00:15:00\t-0001-01-01 00:00:00\t+99999-03-18 12:03:17'], None, False, False),
        ('date_ltz_comparison',
         ("SELECT DATE '1969-12-31' = TIMESTAMP_LTZ '1969-12-31T01:00:00+01:00', TIMESTAMP_LTZ "
          "'1970-01-01T01:00:00+01:00' < TIMESTAMP_NTZ '1970-01-01 00:00:00.000001', TIMESTAMP_NTZ "
          "'1970-01-01' = TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00', CAST(NULL AS DATE) = TIMESTAMP_LTZ "
          "'1970-01-01'"),
         ['true\ttrue\ttrue\t\\N'], None, False, False),
        ('string_timestamp_comparison',
         ("SELECT '1996-09-09 12:12:12.4' = TIMESTAMP('1996-09-09 12:12:12.4'), TIMESTAMP_LTZ "
          "'1970-01-01' = '1970-01-01T01:00:00+01:00', TIMESTAMP_NTZ '2024-02-29 00:00:00' < "
          "'2024-2-29T0:0:0.000001', TIMESTAMP('1996-09-09 12:12:12.4') = CAST(NULL AS STRING)"),
         ['true\ttrue\ttrue\t\\N'], None, False, False),
        ('offset_shapes',
         ("SELECT TIMESTAMP '2024-01-01 00:15:00+1', TIMESTAMP '2024-01-01T00:15:00+0130', TIMESTAMP "
          "'2024-01-01 00:15:00 -2:30', TIMESTAMP '2024-01-01 00:15:00+01:5'"),
         ['2023-12-31 23:15:00\t2023-12-31 22:45:00\t2024-01-01 02:45:00\t2023-12-31 23:10:00'], None, False, False),
        ('cast_offset_shapes',
         ("SELECT CAST('2024-01-01T00:15:00+0130' AS TIMESTAMP), CAST('-0001' AS TIMESTAMP_LTZ), "
          'TYPEOF(CAST(NULL AS TIMESTAMP_LTZ))'),
         ['2023-12-31 22:45:00\t-0001-01-01 00:00:00\ttimestamp'], None, False, False),
        ('offset_fraction_precision',
         ("SELECT CAST('2024-01-01T00:15:00.123456+0130' AS TIMESTAMP_NTZ), CAST('2024-01-01T00:15:00Z' "
          "AS TIMESTAMP_NTZ), TIMESTAMP_NTZ '2024-01-01 00:15:00' = '2024-01-01T00:15:00-2:30'"),
         ['2024-01-01 00:15:00.123456\t2024-01-01 00:15:00\ttrue'], None, False, False),
        ('utc_zone_aliases',
         ("SELECT TIMESTAMP_LTZ '2024-01-01 00:15:00 UTC', CAST('2024-01-01 00:15:00 GMT+01:30' AS "
          "TIMESTAMP_LTZ), CAST('2024-01-01 00:15:00 UT-02:00' AS TIMESTAMP_NTZ)"),
         ['2024-01-01 00:15:00\t2023-12-31 22:45:00\t2024-01-01 00:15:00'], None, False, False),
        ('offset_seconds',
         ("SELECT TIMESTAMP_LTZ '1970-01-01T00:00:30.123456+00:00:31', CAST('1970-01-01T00:00:00-000031' "
          "AS TIMESTAMP_LTZ), CAST('1970-01-01T00:00:00 GMT+00:00:31' AS TIMESTAMP_NTZ)"),
         ['1969-12-31 23:59:59.123456\t1970-01-01 00:00:31\t1970-01-01 00:00:00'], None, False, False),
        ('timestamp_type_reset',
         ("SET spark.sql.timestampType=TIMESTAMP_NTZ; SELECT TIMESTAMP '-0001', CAST('2024-01-02' AS "
          'TIMESTAMP), TYPEOF(CAST(NULL AS TIMESTAMP)); RESET spark.sql.timestampType; SET '
          'spark.sql.timestampType'),
         ['spark.sql.timestampType\tTIMESTAMP_NTZ',
          '-0001-01-01 00:00:00\t2024-01-02 00:00:00\ttimestamp_ntz',
          'spark.sql.timestampType\tTIMESTAMP_LTZ'], None, False, False),
        ('timestamp_constructor_setting',
         ("SET spark.sql.timestampType=TIMESTAMP_NTZ; SELECT TIMESTAMP('1991-12-06 00:00:00.0'), "
          "TYPEOF(TIMESTAMP(NULL)), TYPEOF(TIMESTAMP '1991-12-06'), TYPEOF(CAST('1991-12-06' AS "
          "TIMESTAMP)), TIMESTAMP(DATE '1969-12-31'); RESET spark.sql.timestampType"),
         ['spark.sql.timestampType\tTIMESTAMP_NTZ',
          '1991-12-06 00:00:00\ttimestamp\ttimestamp_ntz\ttimestamp_ntz\t1969-12-31 00:00:00'], None, False, False),
        ('to_timestamp_variants',
         ("SELECT TO_TIMESTAMP_NTZ(NULL), TO_TIMESTAMP_NTZ('2016-12-31 00:12:00'), "
          "TO_TIMESTAMP_LTZ(NULL), TO_TIMESTAMP_LTZ(TO_DATE('2016-12-31')), TYPEOF(TO_TIMESTAMP(NULL)); "
          'SET spark.sql.timestampType=TIMESTAMP_NTZ; SELECT TYPEOF(TO_TIMESTAMP(NULL)), '
          "TYPEOF(TO_TIMESTAMP_LTZ(NULL)), TO_TIMESTAMP('1970-01-01T01:00:00+01:00'); RESET "
          'spark.sql.timestampType'),
         ['\\N\t2016-12-31 00:12:00\t\\N\t2016-12-31 00:00:00\ttimestamp',
          'spark.sql.timestampType\tTIMESTAMP_NTZ',
          'timestamp_ntz\ttimestamp\t1970-01-01 01:00:00'], None, False, False),
        ('nonleap_date_literal',
         "SELECT DATE '1900-2-29'",
         [], 'invalid DATE literal', False, False),
        ('partial_date_timestamp_literal',
         "SELECT DATE '2024-2T10:00:00'",
         [], 'invalid DATE literal', False, False),
        ('invalid_timestamp_hour',
         "SELECT TIMESTAMP_NTZ '2024-02-29 24:00:00'",
         [], 'invalid TIMESTAMP_NTZ literal', False, False),
        ('ntz_literal_with_zone',
         "SELECT TIMESTAMP_NTZ '2024-02-29 00:00:00Z'",
         [], 'invalid TIMESTAMP_NTZ literal', False, False),
        ('invalid_ntz_offset',
         "SELECT CAST('2024-01-01T00:15:00+18:01' AS TIMESTAMP_NTZ)",
         [], 'invalid Spark temporal input', False, False),
        ('invalid_ntz_utc_offset',
         "SELECT CAST('2024-01-01 00:15:00 UTC+19:00' AS TIMESTAMP_NTZ)",
         [], 'invalid Spark temporal input', False, False),
        ('invalid_ltz_clock',
         "SELECT CAST('2024-01-01 00:15 UTC' AS TIMESTAMP_LTZ)",
         [], 'invalid Spark temporal input', False, False),
        ('out_of_range_ltz_offset',
         "SELECT CAST('2024-01-01T00:15:00+18:00:01' AS TIMESTAMP_LTZ)",
         [], 'invalid Spark temporal input', False, False),
        ('invalid_ntz_offset_seconds',
         "SELECT CAST('2024-01-01T00:15:00-000060' AS TIMESTAMP_NTZ)",
         [], 'invalid Spark temporal input', False, False),
        ('malformed_ltz_offset',
         "SELECT CAST('2024-01-01T00:15:00+01:2:03' AS TIMESTAMP_LTZ)",
         [], 'invalid Spark temporal input', False, False),
        ('invalid_date_cast',
         "SELECT CAST('2023-2-29' AS DATE)",
         [], 'invalid Spark temporal input', False, False),
        ('invalid_ltz_comparison',
         "SELECT TIMESTAMP_LTZ '2024-01-01' = 'invalid'",
         [], 'invalid Spark temporal input', False, False),
        ('invalid_ntz_conversion',
         "SELECT TO_TIMESTAMP_NTZ('invalid')",
         [], 'invalid Spark temporal input', False, False),
    ),
    "spark_sql_division": (
        ('numeric_division',
         ('SELECT 3 / 2, 2 + 9 / 3 * 2, 8 / 4 / 2, CAST(3 AS FLOAT) / 2, 3.0BD / 2D, NULL / 1, 1 / NULL, '
          "NULL / NULL, CAST(NULL AS DOUBLE) / 0, CAST('bad' AS DOUBLE) / NULL; SELECT x / y FROM VALUES "
          '(3, 2), (NULL, 2) AS t(x,y); DESCRIBE QUERY SELECT 3 / 2 AS ratio, 3 DIV 2 AS whole'),
         ['1.5\t8.0\t1.0\t1.5\t1.5\t\\N\t\\N\t\\N\t\\N\t\\N',
          '1.5',
          '\\N',
          'ratio\tdouble\t\\N',
          'whole\tbigint\t\\N'], None, False, False),
        ('text_coercion',
         ("SELECT 4 / '2', 4.4 / '2', 4.4 / '2.2', '3.0' / '2.0', '4' / 2, CAST(NULL AS STRING) / 0, "
          "'bad' / NULL; SELECT k, x / 2 FROM VALUES (1, '9'), (2, NULL) AS t(k,x) ORDER BY k; DESCRIBE "
          "QUERY SELECT 4 / '2' AS int_text, 4.4 / '2' AS decimal_text"),
         ['2.0\t2.2\t2.0\t1.5\t2.0\t\\N\t\\N',
          '1\t4.5',
          '2\t\\N',
          'int_text\tdouble\t\\N',
          'decimal_text\tdouble\t\\N'], None, False, False),
        ('nonintegral_text',
         "SELECT 4 / '1.5'",
         [], '', False, False),
        ('malformed_text',
         "SELECT 'bad' / 2D",
         [], '', False, False),
        ('parenthesized_division',
         ('SELECT x / y / z, x / (y / z), (x / y) / (z / y) FROM VALUES (24, 6, 2), (24, 6, NULL) AS '
          't(x,y,z)'),
         ['2.0\t8.0\t12.0', '\\N\t\\N\t\\N'], None, False, False),
        ('divide_by_zero',
         'SELECT 1 / 0',
         [], 'zero', True, False),
        ('negative_zero',
         'SELECT 1 / x FROM VALUES (-0.0D) AS t(x)',
         [], 'zero', True, False),
        ('unsupported_exact_decimal',
         'SELECT 1.0BD / 3',
         [], 'exact DECIMAL division is not supported', False, False),
        ('boolean_operand',
         'SELECT TRUE / 2',
         [], 'division requires numeric or STRING operands', False, False),
    ),
    "spark_sql_atomic_comparison": (
        ('string_atomic_coercion',
         ("SELECT ' ' = X'0020', ' ' >= X'001F', X'001F' > ' ', CAST(NULL AS STRING) = X'0020'; SELECT "
          "'yes' = TRUE, FALSE <=> 'NO', DATE '2024-02-01' = ' 2024-2-1 ', CAST(NULL AS STRING) <=> "
          "CAST(NULL AS DATE); SELECT k FROM VALUES (1, '2024-02-01'), (2, '2023-12-31'), (3, NULL) AS "
          "t(k,d) WHERE d >= DATE '2024-01-01'"),
         ['false\ttrue\tfalse\t\\N', 'true\ttrue\ttrue\ttrue', '1'], None, False, False),
        ('unsupported_boolean_text',
         "SELECT TRUE = 'unknown'",
         [], '', False, False),
        ('unsupported_off',
         "SELECT FALSE = 'OFF'",
         [], '', False, False),
        ('invalid_date_text',
         "SELECT DATE '2024-01-01' = '2023-02-29'",
         [], '', False, False),
        ('exact_float_coercion',
         ('SELECT CAST(1.000000059604644775390625BD AS FLOAT) = CAST(1 AS FLOAT) AS midpoint, '
          "CAST(1.0000000596046447753906250001BD AS FLOAT) > CAST(1 AS FLOAT) AS above, '2147483648' > "
          "2147483647, 1.25BD = '1.25'; SELECT value = 1.5D FROM VALUES ('1.5'), (NULL) AS t(value)"),
         ['true\ttrue\ttrue\ttrue', 'true', '\\N'], None, False, False),
        ('bad_numeric_text',
         "SELECT 'bad' = 1",
         [], '', False, False),
    ),
    "spark_sql_type_inspection": (
        ('scalar_and_distributed_types',
         ('SELECT TYPEOF(NULL), TYPEOF(TRUE), TYPEOF(1Y), TYPEOF(1S), TYPEOF(1), TYPEOF(1L); SELECT '
          "TYPEOF(CAST(1.0 AS FLOAT)), TYPEOF(1.0D), TYPEOF(1.2), TYPEOF(DATE '1986-05-23'), "
          "TYPEOF(X'ABCD'), TYPEOF('SPARK'); SELECT TYPEOF(n), TYPEOF(s), TYPEOF(v) FROM VALUES (1, "
          "CAST(NULL AS STRING), NULL) AS t(n,s,v); SELECT TYPEOF(CAST('bad' AS INT)), TYPEOF(1 / 0)"),
         ['void\tboolean\ttinyint\tsmallint\tint\tbigint',
          'float\tdouble\tdecimal(2,1)\tdate\tbinary\tstring',
          'int\tstring\tvoid',
          'int\tdouble'], None, False, False),
        ('unknown_operand',
         'SELECT TYPEOF(no_such_column)',
         None, 'unknown column: no_such_column', False, False),
    ),
    "spark_sql_date_functions": (
        ('unix_date',
         ("SELECT UNIX_DATE(DATE('1970-01-01')), UNIX_DATE(DATE('2020-12-04')), UNIX_DATE(NULL); SELECT "
          "UNIX_DATE(d) AS days FROM VALUES (DATE '1969-12-31'), (DATE '1970-01-02') AS t(d) ORDER BY "
          'days; DESC QUERY SELECT UNIX_DATE(NULL) AS days'),
         ['0\t18600\t\\N', '-1', '1', 'days\tint\t\\N'], None, False, False),
        ('unix_date_requires_date',
         "SELECT UNIX_DATE('1970-01-01')",
         None, 'UNIX_DATE requires DATE', False, False),
        ('date_from_unix_date',
         ('SELECT DATE_FROM_UNIX_DATE(0), DATE_FROM_UNIX_DATE(1000), DATE_FROM_UNIX_DATE(NULL); SELECT '
          "DATE_FROM_UNIX_DATE(-1S), DATE_FROM_UNIX_DATE('1'); SELECT UNIX_DATE(DATE_FROM_UNIX_DATE(n)) "
          'AS days FROM VALUES (-1000), (1000) AS t(n) ORDER BY days'),
         ['1970-01-01\t1972-09-27\t\\N', '1969-12-31\t1970-01-02', '-1000', '1000'], None, False, False),
        ('unix_date_offset_bigint',
         'SELECT DATE_FROM_UNIX_DATE(1L)',
         None, 'requires INT', False, False),
        ('unix_date_offset_fractional',
         'SELECT DATE_FROM_UNIX_DATE(1.5)',
         None, 'requires INT', False, False),
        ('unix_date_offset_malformed_text',
         "SELECT DATE_FROM_UNIX_DATE('bad')",
         None, 'to INT32', False, False),
        ('last_day_constants',
         "SELECT LAST_DAY('2000-02-01'), LAST_DAY(DATE '1900-02-04'), LAST_DAY(NULL)",
         ['2000-02-29\t1900-02-28\t\\N'], None, False, False),
        ('last_day_column',
         ("SELECT k, LAST_DAY(d) FROM VALUES (1, DATE '2024-02-01'), (2, NULL), (3, DATE '2024-12-01') AS "
          't(k,d) ORDER BY k'),
         ['1\t2024-02-29', '2\t\\N', '3\t2024-12-31'], None, False, False),
        ('last_day_text_column',
         ("SELECT k, CAST(s AS DATE), LAST_DAY(s) FROM VALUES (1, ' 2024-2-1 '), (2, NULL), (3, "
          "'1900-02-02'), (4, '2024'), (5, '2024-2'), (6, '+2024-2-3T15:45:00'), (7, '+0002024-2') AS "
          't(k,s) ORDER BY k'),
         ['1\t2024-02-01\t2024-02-29',
          '2\t\\N\t\\N',
          '3\t1900-02-02\t1900-02-28',
          '4\t2024-01-01\t2024-01-31',
          '5\t2024-02-01\t2024-02-29',
          '6\t2024-02-03\t2024-02-29',
          '7\t2024-02-01\t2024-02-29'], None, False, False),
        ('extended_date_cast',
         "SELECT CAST('+0002024-2' AS DATE)",
         ['2024-02-01'], None, False, False),
        ('date_constructor',
         "SELECT TO_DATE(s), DATE(s) FROM VALUES ('2024-2') AS t(s)",
         ['2024-02-01\t2024-02-01'], None, False, False),
        ('date_constructor_null',
         "SELECT TO_DATE(NULL), TO_DATE(TIMESTAMP_NTZ '2024-2-3 12:34:56')",
         ['\\N\t2024-02-03'], None, False, False),
        ('make_date_constants',
         "SELECT MAKE_DATE(2019, 1, 1), MAKE_DATE(12, 12, 12), MAKE_DATE('2024', 2, 29)",
         ['2019-01-01\t0012-12-12\t2024-02-29'], None, False, False),
        ('make_date_extended_years',
         'select make_date(999999, 3, 18), make_date(-1, 1, 28)',
         ['+999999-03-18\t-0001-01-28'], None, False, False),
        ('make_date_year_zero',
         'SELECT MAKE_DATE(0, 2, 29), MAKE_DATE(10000, 1, 1)',
         ['0000-02-29\t+10000-01-01'], None, False, False),
        ('make_date_string_output',
         ('SELECT CAST(MAKE_DATE(-1, 1, 28) AS STRING), STRING(MAKE_DATE(0, 2, 29)), '
          'STRING(MAKE_DATE(999999, 3, 18)), STRING(CAST(NULL AS DATE))'),
         ['-0001-01-28\t0000-02-29\t+999999-03-18\t\\N'], None, False, False),
        ('date_literal_extended_years',
         "SELECT DATE '-0001-1-28', CAST('+999999-03-18' AS DATE)",
         ['-0001-01-28\t+999999-03-18'], None, False, False),
        ('date_constructor_extended_years',
         ("SELECT k, DATE(s) FROM VALUES (1,'-0001-1-28'), (2,'+999999-03-18'), (3,'0000-02-29') AS "
          't(k,s) ORDER BY k'),
         ['1\t-0001-01-28', '2\t+999999-03-18', '3\t0000-02-29'], None, False, False),
        ('date_arithmetic_text_dates',
         ("SELECT k, DATE_ADD(s, 1), DATE_SUB(s, 1), DATEDIFF(s, DATE '2024-02-01') FROM VALUES "
          "(1,'2024-02-29'), (2,NULL) AS t(k,s) ORDER BY k"),
         ['1\t2024-03-01\t2024-02-28\t28', '2\t\\N\t\\N\t\\N'], None, False, False),
        ('date_arithmetic_text_offsets',
         ("SELECT k, DATE_ADD(DATE '2024-02-29', n), DATE_SUB(DATE '2024-02-29', n) FROM VALUES (1, ' +2 "
          "'), (2, '-1'), (3, NULL) AS t(k,n) ORDER BY k"),
         ['1\t2024-03-02\t2024-02-27', '2\t2024-02-28\t2024-03-01', '3\t\\N\t\\N'], None, False, False),
        ('datediff_large_domain',
         ('SELECT DATEDIFF(MAKE_DATE(5000000,1,1), MAKE_DATE(-5000000,1,1)), '
          "DATE_DIFF(MAKE_DATE(-5000000,1,1), MAKE_DATE(5000000,1,1)), DATEDIFF(NULL, CAST('bad date' AS "
          'DATE))'),
         ['-642542296\t642542296\t\\N'], None, False, False),
        ('make_date_column',
         'SELECT k, MAKE_DATE(y, 2, 1) FROM VALUES (1, 2024), (2, NULL) AS t(k,y) ORDER BY k',
         ['1\t2024-02-01', '2\t\\N'], None, False, False),
        ('invalid_day_count',
         "SELECT DATE_ADD(DATE '2024-02-29', n) FROM VALUES ('1.5') AS t(n)",
         None, 'to INT32', False, False),
        ('null_date_short_circuit',
         ("SELECT DATE_ADD(NULL, 'bad'), DATE_SUB(NULL, 'bad'); SELECT k, DATE_ADD(d, n), DATE_SUB(d, n) "
          "FROM VALUES (1, NULL, 'bad'), (2, DATE '2024-02-29', '1') AS t(k,d,n) ORDER BY k"),
         ['\\N\t\\N', '1\t\\N\t\\N', '2\t2024-03-01\t2024-02-28'], None, False, False),
        ('last_day_nonleap',
         "SELECT LAST_DAY(s) FROM VALUES ('1900-02-29'), ('2024-02-01') AS t(s)",
         None, 'date', True, False),
        ('last_day_infinity',
         "SELECT LAST_DAY(s) FROM VALUES ('infinity'), ('2024-02-01') AS t(s)",
         None, 'date', True, False),
        ('last_day_partial_timestamp',
         "SELECT LAST_DAY(s) FROM VALUES ('2024-02T15:45:00'), ('2024-02-01') AS t(s)",
         None, 'date', True, False),
        ('make_date_invalid_month',
         'SELECT MAKE_DATE(2000, 13, 1)',
         None, 'date', True, False),
        ('make_date_nonleap',
         'SELECT MAKE_DATE(1900, 2, 29)',
         None, 'date', True, False),
        ('truncation',
         ("SELECT TRUNC(d, f) AS d FROM VALUES (1, '2024-05-19', 'week'), (2, '2024-02-29', 'Mm'), (3, "
          "'2024-05-19', 'quarter'), (4, '2024-05-19', 'yy'), (5, '2024-05-19', 'day'), (6, '2024-05-19', "
          "' week '), (7, NULL, 'month'), (8, '2024-05-19', NULL) AS t(k,d,f) ORDER BY k; DESC QUERY "
          "SELECT TRUNC(TIMESTAMP_NTZ '2024-05-19 12:30:00', 'MON') AS d"),
         ['2024-05-13',
          '2024-02-01',
          '2024-04-01',
          '2024-01-01',
          '\\N',
          '\\N',
          '\\N',
          '\\N',
          'd\tdate\t\\N'], None, False, False),
        ('add_months',
         ("SELECT ADD_MONTHS(d, m) FROM VALUES (1, DATE '2024-01-31', 1), (2, DATE '2023-03-31', -1), (3, "
          "DATE '2024-02-29', 1), (4, DATE '0000-01-31', -1), (5, DATE '2024-12-31', 2), (6, NULL, 2), "
          "(7, DATE '2024-01-31', NULL) AS t(k,d,m) ORDER BY k; SELECT ADD_MONTHS('2024-01-31', ' +1 '), "
          "ADD_MONTHS(DATE '2024-01-31', 1L); DESC QUERY SELECT ADD_MONTHS(DATE '2024-01-31', 1) AS d"),
         ['2024-02-29',
          '2023-02-28',
          '2024-03-29',
          '-0001-12-31',
          '2025-02-28',
          '\\N',
          '\\N',
          '2024-02-29\t2024-02-29',
          'd\tdate\t\\N'], None, False, False),
        ('date_parts',
         ("SELECT YEAR(DATE '1500-1-1'), QUARTER(DATE '2024-4-1'), MONTH(TIMESTAMP_NTZ '1582-10-15 "
          "13:10:15'), DAY(DATE '2024-2-29'), DAYOFMONTH(DATE '2024-2-29'), DAYOFYEAR(DATE '2024-12-31'), "
          "YEAR(NULL); DESC QUERY SELECT YEAR(DATE '2024') AS y"),
         ['1500\t2\t10\t29\t29\t366\t\\N', 'y\tint\t\\N'], None, False, False),
        ('weekday_parts',
         ("SELECT DAYOFWEEK(DATE '2024-6-2'), DAYOFWEEK(DATE '2024-6-3'), WEEKDAY(DATE '2024-6-2'), "
          "WEEKDAY(DATE '2024-6-3'), WEEKOFYEAR(DATE '2021-1-1'), WEEKOFYEAR(TIMESTAMP_NTZ '2018-12-31 "
          "23:59:59'), DAYOFWEEK(NULL), WEEKDAY(NULL), WEEKOFYEAR(NULL)"),
         ['1\t2\t6\t0\t53\t1\t\\N\t\\N\t\\N'], None, False, False),
        ('time_parts',
         ("SELECT HOUR(TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'), MINUTE(TIMESTAMP_NTZ "
          "'2024-1-1T2:5:7'), SECOND(TIMESTAMP_NTZ '2024-1-1T2:5:7.999999'), SECOND(DATE '2024-1-1'), "
          'HOUR(NULL), MINUTE(CAST(NULL AS TIMESTAMP_NTZ)); DESC QUERY SELECT SECOND(TIMESTAMP_NTZ '
          "'2024-1-1') AS s"),
         ['23\t5\t7\t0\t\\N\t\\N', 's\tint\t\\N'], None, False, False),
        ('extract_fields',
         ("SELECT EXTRACT(YEAROFWEEK FROM DATE '2021-1-1'), EXTRACT(dow FROM DATE '2024-6-2'), "
          "EXTRACT(dow_iso FROM DATE '2024-6-2'), DATE_PART('mOn', DATE '2024-6-2'), EXTRACT(SECOND FROM "
          "TIMESTAMP_NTZ '1969-12-31T23:59:59.999999'), DATE_PART('seconds', TIMESTAMP_NTZ "
          "'2024-1-1T0:0:0.000001'), DATE_PART(NULL, DATE '2024'); DESC QUERY SELECT EXTRACT(SECOND FROM "
          'NULL) AS s, DATE_PART(NULL, NULL) AS n'),
         ['2020\t1\t7\t6\t59.999999\t0.000001\t\\N', 's\tdecimal(8,6)\t\\N', 'n\tdouble\t\\N'], None, False, False),
        ('date_add_sub',
         ("SELECT DATE_ADD(DATE '2024-2-28', 1Y), DATEADD('2024-2-28', ' +2 '), DATE_SUB(TIMESTAMP_NTZ "
          "'2024-3-1 12:00:00', 1S), DATE_SUB(DATE '2024', -1), DATE_ADD(NULL, 1), DATE_SUB(DATE '2024', "
          "NULL); SELECT COUNT(*) FROM slice_source WHERE DATE_ADD(DATE '2024-2-27', CAST(user_id AS "
          "INT)) = DATE '2024-2-29'"),
         ['2024-02-29\t2024-03-01\t2024-02-29\t2024-01-02\t\\N\t\\N', '2'], None, False, False),
        ('operator_arithmetic',
         ("SELECT DATE '2001-9-28' + 7Y, 7S + DATE '2001-9-28', DATE '2001-10-1' - 7, DATE '2024-2-28' + "
          "1 + 1, DATE '2024' + NULL, NULL + DATE '2024', DATE '2024' - NULL; SELECT COUNT(*) FROM "
          "slice_source WHERE CAST(user_id AS INT) + DATE '2024-2-27' = DATE '2024-2-29'"),
         ['2001-10-05\t2001-10-05\t2001-09-24\t2024-03-01\t\\N\t\\N\t\\N', '2'], None, False, False),
        ('datediff',
         ("SELECT DATEDIFF(DATE '1582-10-15', '1582-10-04'), DATE_DIFF('2000-2-28', '2000-3-1'), "
          "DATEDIFF(TIMESTAMP_NTZ '1969-12-31T23:59:59', TIMESTAMP_NTZ '1970-1-1T0:0:1'), DATEDIFF(NULL, "
          "DATE '2024'); SELECT COUNT(*) FROM slice_source WHERE DATEDIFF(DATE_ADD(DATE '2024', "
          "CAST(user_id AS INT)), DATE '2024') = 2; DESC QUERY SELECT DATEDIFF(DATE '2024', DATE '2024') "
          'AS d'),
         ['11\t-2\t-1\t\\N', '2', 'd\tint\t\\N'], None, False, False),
        ('invalid_year_input',
         "SELECT YEAR('2023-13-01')",
         [], 'invalid Spark temporal input', False, False),
        ('unsupported_extract',
         "SELECT EXTRACT(EPOCH FROM DATE '2024')",
         [], 'unsupported EXTRACT field', False, False),
        ('bigint_day_count',
         "SELECT DATE_ADD(DATE '2024', 1L)",
         [], 'day count requires INT, SMALLINT or TINYINT', False, False),
        ('fractional_day_count',
         "SELECT DATE_SUB(DATE '2024', '1.2')",
         [], 'to INT32', False, False),
        ('overflowing_day_count',
         "SELECT DATE_ADD(DATE '2024', '2147483648')",
         [], 'to INT32', False, False),
        ('string_operator_day_count',
         "SELECT DATE '2024' + '1'",
         [], 'day count requires INT, SMALLINT or TINYINT', False, False),
        ('bigint_operator_day_count',
         "SELECT DATE '2024' - 1L",
         [], 'day count requires INT, SMALLINT or TINYINT', False, False),
        ('nonliteral_date_part',
         "SELECT DATE_PART(user_id, DATE '2024') FROM slice_source",
         [], 'requires a string literal or NULL', False, False),
    ),
    "spark_sql_window_range": (
        ("year_month_interval_equivalence", None, None, None, False, False),
        ('ascending_fractional_bound',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY CAST(user_id AS DOUBLE) NULLS FIRST RANGE BETWEEN '
          'CURRENT ROW AND 2.5 FOLLOWING) FROM slice_source'),
         None, None, False, True),
        ('descending_named_window',
         ('SELECT user_id, COUNT(*) OVER w FROM slice_source WINDOW w AS (ORDER BY CAST(user_id AS '
          'DOUBLE) DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND .5 FOLLOWING)'),
         None, None, False, True),
        ('float_boundary_precision',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY k NULLS FIRST RANGE BETWEEN CURRENT ROW AND .5 '
          'FOLLOWING) FROM (SELECT user_id, CASE user_id WHEN 0 THEN 1F WHEN 1 THEN 1.5F ELSE 1.500001F '
          'END AS k FROM slice_source WHERE user_id <= 2) t ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('integer_day_offset',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING) AS latest FROM '
          "(SELECT DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS d FROM slice_source) t ORDER BY d"),
         ['\\N\t\\N',
          '2024-02-28\t2024-03-01',
          '2024-02-29\t2024-03-02',
          '2024-02-29\t2024-03-02',
          '2024-03-01\t2024-03-03',
          '2024-03-01\t2024-03-03',
          '2024-03-02\t2024-03-03',
          '2024-03-02\t2024-03-03',
          '2024-03-03\t2024-03-03',
          '2024-03-03\t2024-03-03'], None, False, False),
        ('day_interval',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 2 DAYS FOLLOWING) AS '
          "latest FROM (SELECT DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS d FROM slice_source) "
          't ORDER BY d'),
         ['\\N\t\\N',
          '2024-02-28\t2024-03-01',
          '2024-02-29\t2024-03-02',
          '2024-02-29\t2024-03-02',
          '2024-03-01\t2024-03-03',
          '2024-03-01\t2024-03-03',
          '2024-03-02\t2024-03-03',
          '2024-03-02\t2024-03-03',
          '2024-03-03\t2024-03-03',
          '2024-03-03\t2024-03-03'], None, False, False),
        ('timestamp_day_interval',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 2 DAYS FOLLOWING) AS '
          "latest FROM (SELECT CAST(DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS TIMESTAMP_NTZ) "
          'AS d FROM slice_source) t ORDER BY d'),
         ['\\N\t\\N',
          '2024-02-28 00:00:00\t2024-03-01 00:00:00',
          '2024-02-29 00:00:00\t2024-03-02 00:00:00',
          '2024-02-29 00:00:00\t2024-03-02 00:00:00',
          '2024-03-01 00:00:00\t2024-03-03 00:00:00',
          '2024-03-01 00:00:00\t2024-03-03 00:00:00',
          '2024-03-02 00:00:00\t2024-03-03 00:00:00',
          '2024-03-02 00:00:00\t2024-03-03 00:00:00',
          '2024-03-03 00:00:00\t2024-03-03 00:00:00',
          '2024-03-03 00:00:00\t2024-03-03 00:00:00'], None, False, False),
        ('normalized_day_hours',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 DAY 24 HOURS '
          "FOLLOWING) AS latest FROM (SELECT CAST(DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS "
          'TIMESTAMP_NTZ) AS d FROM slice_source) t ORDER BY d'),
         ['\\N\t\\N',
          '2024-02-28 00:00:00\t2024-03-01 00:00:00',
          '2024-02-29 00:00:00\t2024-03-02 00:00:00',
          '2024-02-29 00:00:00\t2024-03-02 00:00:00',
          '2024-03-01 00:00:00\t2024-03-03 00:00:00',
          '2024-03-01 00:00:00\t2024-03-03 00:00:00',
          '2024-03-02 00:00:00\t2024-03-03 00:00:00',
          '2024-03-02 00:00:00\t2024-03-03 00:00:00',
          '2024-03-03 00:00:00\t2024-03-03 00:00:00',
          '2024-03-03 00:00:00\t2024-03-03 00:00:00'], None, False, False),
        ('second_below_day_boundary',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 DAY 23 HOURS 59 '
          "MINUTES 59 SECONDS FOLLOWING) AS latest FROM (SELECT CAST(DATE_ADD(DATE '2024-02-28', "
          'CAST(user_id AS INT)) AS TIMESTAMP_NTZ) AS d FROM slice_source) t ORDER BY d'),
         ['\\N\t\\N',
          '2024-02-28 00:00:00\t2024-02-29 00:00:00',
          '2024-02-29 00:00:00\t2024-03-01 00:00:00',
          '2024-02-29 00:00:00\t2024-03-01 00:00:00',
          '2024-03-01 00:00:00\t2024-03-02 00:00:00',
          '2024-03-01 00:00:00\t2024-03-02 00:00:00',
          '2024-03-02 00:00:00\t2024-03-03 00:00:00',
          '2024-03-02 00:00:00\t2024-03-03 00:00:00',
          '2024-03-03 00:00:00\t2024-03-03 00:00:00',
          '2024-03-03 00:00:00\t2024-03-03 00:00:00'], None, False, False),
        ('numeric_key_rejects_interval',
         'SELECT COUNT(*) OVER (ORDER BY user_id RANGE INTERVAL 1 DAY PRECEDING) FROM slice_source',
         None, 'interval RANGE requires DATE or TIMESTAMP_NTZ', False, False),
        ('date_subday_interval',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 48 HOURS FOLLOWING) '
          "AS latest FROM (SELECT DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS d FROM "
          'slice_source) t ORDER BY d'),
         None, 'DATE RANGE interval must use only DAY', False, False),
        ('interval_overflow',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 9223372036854775807 '
          "SECONDS FOLLOWING) AS latest FROM (SELECT CAST(DATE_ADD(DATE '2024-02-28', CAST(user_id AS "
          'INT)) AS TIMESTAMP_NTZ) AS d FROM slice_source) t ORDER BY d'),
         None, 'day-time interval exceeds Spark range', False, False),
        ('inverted_interval_bounds',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN INTERVAL 25 HOURS FOLLOWING AND INTERVAL 1 DAY '
          "FOLLOWING) AS latest FROM (SELECT CAST(DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS "
          'TIMESTAMP_NTZ) AS d FROM slice_source) t ORDER BY d'),
         None, 'invalid window frame boundary order', False, False),
        ('date_rejects_bigint',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND 2L FOLLOWING) AS latest FROM '
          "(SELECT DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS d FROM slice_source) t ORDER BY d"),
         None, 'DATE RANGE offset must have type INT', False, False),
        ('month_end_clamp',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 MONTH FOLLOWING) '
          "FROM (SELECT CASE user_id WHEN 0 THEN DATE '2024-01-31' WHEN 1 THEN DATE '2024-02-29' WHEN 2 "
          "THEN DATE '2024-03-01' WHEN 3 THEN DATE '2024-03-30' WHEN 4 THEN DATE '2024-03-31' ELSE "
          'CAST(NULL AS DATE) END AS d FROM slice_source) t ORDER BY d'),
         ['\\N\t\\N',
          '2024-01-31\t2024-02-29',
          '2024-02-29\t2024-03-01',
          '2024-02-29\t2024-03-01',
          '2024-03-01\t2024-03-31',
          '2024-03-01\t2024-03-31',
          '2024-03-30\t2024-03-31',
          '2024-03-30\t2024-03-31',
          '2024-03-31\t2024-03-31',
          '2024-03-31\t2024-03-31'], None, False, False),
        ('quoted_month_end_clamp',
         ("SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL '0-1' YEAR TO MONTH "
          "FOLLOWING) FROM (SELECT CASE user_id WHEN 0 THEN DATE '2024-01-31' WHEN 1 THEN DATE "
          "'2024-02-29' WHEN 2 THEN DATE '2024-03-01' WHEN 3 THEN DATE '2024-03-30' WHEN 4 THEN DATE "
          "'2024-03-31' ELSE CAST(NULL AS DATE) END AS d FROM slice_source) t ORDER BY d"),
         ['\\N\t\\N',
          '2024-01-31\t2024-02-29',
          '2024-02-29\t2024-03-01',
          '2024-02-29\t2024-03-01',
          '2024-03-01\t2024-03-31',
          '2024-03-01\t2024-03-31',
          '2024-03-30\t2024-03-31',
          '2024-03-30\t2024-03-31',
          '2024-03-31\t2024-03-31',
          '2024-03-31\t2024-03-31'], None, False, False),
        ('bad_quoted_month',
         ("SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL '1-12' YEAR TO MONTH "
          "FOLLOWING) FROM (SELECT CASE user_id WHEN 0 THEN DATE '2024-01-31' WHEN 1 THEN DATE "
          "'2024-02-29' WHEN 2 THEN DATE '2024-03-01' WHEN 3 THEN DATE '2024-03-30' WHEN 4 THEN DATE "
          "'2024-03-31' ELSE CAST(NULL AS DATE) END AS d FROM slice_source) t ORDER BY d"),
         None, 'invalid YEAR TO MONTH interval', False, False),
        ('mixed_interval_families',
         ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 MONTH 1 DAY '
          "FOLLOWING) FROM (SELECT CASE user_id WHEN 0 THEN DATE '2024-01-31' WHEN 1 THEN DATE "
          "'2024-02-29' WHEN 2 THEN DATE '2024-03-01' WHEN 3 THEN DATE '2024-03-30' WHEN 4 THEN DATE "
          "'2024-03-31' ELSE CAST(NULL AS DATE) END AS d FROM slice_source) t ORDER BY d"),
         None, 'cannot mix year-month and day-time units', False, False),
        ('truncate_fractional_microseconds',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL .000001999 '
          'SECONDS FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('exact_microsecond',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL 0.000001 '
          'SECONDS FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('negative_microsecond',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL -.000001 '
          'SECONDS PRECEDING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('quoted_day_to_second',
         ("SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL '0 "
          "0:0:0.000001999' DAY TO SECOND FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN "
          "TIMESTAMP_NTZ '2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' "
          "ELSE TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) "
          's ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('quoted_hour_to_second',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL '
          "'0:0:0.000001' HOUR TO SECOND FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN "
          "TIMESTAMP_NTZ '2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' "
          "ELSE TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) "
          's ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('quoted_minute_to_second',
         ("SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL '0:0.000001' "
          'MINUTE TO SECOND FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         ['0\t3', '1\t4', '1\t4', '2\t2', '2\t2'], None, False, False),
        ('quoted_hour_overflow',
         ("SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL '1 24' DAY TO "
          "HOUR FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '2024-01-01 "
          "23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE TIMESTAMP_NTZ "
          "'2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s ORDER BY user_id"),
         None, 'quoted day-time interval field out of range', False, False),
        ('quoted_minute_overflow',
         ("SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL '1:60' HOUR "
          'TO MINUTE FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         None, 'quoted day-time interval field out of range', False, False),
        ('quoted_second_overflow',
         ("SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL '1:60' MINUTE "
          'TO SECOND FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         None, 'quoted day-time interval field out of range', False, False),
        ('fractional_minutes',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL .5 MINUTES '
          "FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '2024-01-01 "
          "23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE TIMESTAMP_NTZ "
          "'2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s ORDER BY user_id"),
         None, 'only interval SECOND can have a fractional part', False, False),
        ('fractional_precision_overflow',
         ('SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND INTERVAL 0.0000010001 '
          'SECONDS FOLLOWING) AS n FROM (SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '
          "'2024-01-01 23:59:59.999999' WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' ELSE "
          "TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t FROM slice_source WHERE user_id <= 2) s "
          'ORDER BY user_id'),
         None, 'at most nine fractional digits', False, False),
    ),
}

YEAR_MONTH_INTERVAL_QUERY = ('SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 YEAR 1 MONTH '
 "FOLLOWING) AS latest FROM (SELECT CAST(DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS "
 'TIMESTAMP_NTZ) AS d FROM slice_source) t ORDER BY d')


def compare_year_month_intervals(binary, settings):
    first = execute_sql(binary, settings, YEAR_MONTH_INTERVAL_QUERY)
    second = execute_sql(binary, settings, YEAR_MONTH_INTERVAL_QUERY.replace(
        "1 YEAR 1 MONTH", "'1-1' YEAR TO MONTH"))
    assert first.returncode == second.returncode == 0 and first.stdout == second.stdout, (
        first.stderr, second.stderr)


def execute_sql(binary, settings, query):
    return subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', query],
                          env=settings, capture_output=True, text=True, timeout=30)


def check_temporal_case(binary, settings, case, oracle_rows):
    name, query, expected, error, fold, oracle = case
    if name == 'year_month_interval_equivalence':
        compare_year_month_intervals(binary, settings)
        return
    result = execute_sql(binary, settings, query)
    actual = result.stdout.splitlines()
    if oracle:
        expected = sorted(oracle_rows(query))
        actual.sort()
    if error is None:
        assert result.returncode == 0 and actual == expected, (query, expected, actual, result.stderr)
        return
    diagnostic = result.stderr.lower() if fold else result.stderr
    assert result.returncode != 0 and error in diagnostic, (query, result.stdout, result.stderr)
    if expected is not None:
        assert actual == expected, (query, expected, actual, result.stderr)
