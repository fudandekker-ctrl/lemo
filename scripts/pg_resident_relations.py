"""Resident PG relations scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import json
import struct
from pg_resident_comparison import equal_cell

def check_basic_relations(query, client):
    boolean_rows = "SELECT id FROM (VALUES (1,TRUE),(2,FALSE),(3,NULL)) v(id,keep)"
    for predicate, expected in (
        ("keep", [["1"]]),
        ("NOT keep", [["2"]]),
        ("keep IS TRUE", [["1"]]),
        ("keep IS FALSE", [["2"]]),
        ("keep IS UNKNOWN", [["3"]]),
        ("keep IS NOT TRUE", [["2"], ["3"]]),
        ("keep IS NOT FALSE", [["1"], ["3"]]),
        ("keep IS NOT UNKNOWN", [["1"], ["2"]]),
        ("keep IS NULL", [["3"]]),
        ("keep IS NOT NULL", [["1"], ["2"]]),
    ):
        sql = f"{boolean_rows} WHERE {predicate} ORDER BY id"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    pairs = (
        "SELECT id FROM (VALUES (1,TRUE,TRUE),(2,TRUE,FALSE),(3,TRUE,NULL),"
        "(4,FALSE,TRUE),(5,FALSE,FALSE),(6,FALSE,NULL),"
        "(7,NULL,TRUE),(8,NULL,FALSE),(9,NULL,NULL)) v(id,a,b)"
    )
    for predicate, retained in (
        ("a AND b", [1]),
        ("NOT (a AND b)", [2, 4, 5, 6, 8]),
        ("a OR b", [1, 2, 3, 4, 7]),
        ("NOT (a OR b)", [5]),
    ):
        sql = f"{pairs} WHERE {predicate} ORDER BY id"
        actual = query(sql)
        assert actual == [[str(key)] for key in retained], (sql, actual, retained)

    range_rows = "SELECT id FROM (VALUES (1,0),(2,1),(3,2),(4,3),(5,4),(6,NULL)) v(id,x)"
    for predicate, expected in (
        ("x = 2", [["3"]]),
        ("x <> 2", [["1"], ["2"], ["4"], ["5"]]),
        ("x < 2", [["1"], ["2"]]),
        ("x <= 2", [["1"], ["2"], ["3"]]),
        ("x > 2", [["4"], ["5"]]),
        ("x >= 2", [["3"], ["4"], ["5"]]),
        ("x BETWEEN 1 AND 3", [["2"], ["3"], ["4"]]),
        ("x NOT BETWEEN 1 AND 3", [["1"], ["5"]]),
        ("x BETWEEN ASYMMETRIC 1 AND 3", [["2"], ["3"], ["4"]]),
        ("x NOT BETWEEN ASYMMETRIC 1 AND 3", [["1"], ["5"]]),
        ("x BETWEEN ASYMMETRIC 3 AND 1", []),
        ("x NOT BETWEEN ASYMMETRIC 3 AND 1", [["1"], ["2"], ["3"], ["4"], ["5"]]),
        ("x BETWEEN SYMMETRIC 1 AND 3", [["2"], ["3"], ["4"]]),
        ("x NOT BETWEEN SYMMETRIC 1 AND 3", [["1"], ["5"]]),
        ("x BETWEEN SYMMETRIC 3 AND 1", [["2"], ["3"], ["4"]]),
        ("x NOT BETWEEN SYMMETRIC 3 AND 1", [["1"], ["5"]]),
        ("x IN (1)", [["2"]]),
        ("x NOT IN (1)", [["1"], ["3"], ["4"], ["5"]]),
        ("x IN (1,1)", [["2"]]),
        ("x NOT IN (1,1)", [["1"], ["3"], ["4"], ["5"]]),
        ("x IN (1,3)", [["2"], ["4"]]),
        ("x NOT IN (1,3)", [["1"], ["3"], ["5"]]),
        ("x IN (1,1,NULL)", [["2"]]),
        ("x NOT IN (1,1,NULL)", []),
        ("x IN (NULL::INTEGER)", []),
        ("x NOT IN (NULL::INTEGER)", []),
        ("x = ANY (ARRAY[1,3]::INTEGER[])", [["2"], ["4"]]),
        ("x <> ALL (ARRAY[1,3]::INTEGER[])", [["1"], ["3"], ["5"]]),
        ("x = ANY (ARRAY[1,NULL]::INTEGER[])", [["2"]]),
        ("x <> ALL (ARRAY[1,NULL]::INTEGER[])", []),
        ("x = ANY (ARRAY[]::INTEGER[])", []),
        ("x = SOME (ARRAY[1,3]::INTEGER[])", [["2"], ["4"]]),
        ("x = SOME (ARRAY[1,NULL]::INTEGER[])", [["2"]]),
        ("x = SOME (ARRAY[]::INTEGER[])", []),
        ("x <> ALL (ARRAY[]::INTEGER[])", [["1"], ["2"], ["3"], ["4"], ["5"], ["6"]]),
    ):
        sql = f"{range_rows} WHERE {predicate} ORDER BY id"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    text_rows = "SELECT id FROM (VALUES (1,'你a'),(2,'你好'),(3,'你%'),(4,'你'),(5,NULL),(6,'')) v(id,label)"
    for predicate, expected in (
        ("label LIKE '你_'", [["1"], ["2"], ["3"]]),
        ("label NOT LIKE '你_'", [["4"], ["6"]]),
        ("label LIKE '你!%' ESCAPE '!'", [["3"]]),
        ("label NOT LIKE '你!%' ESCAPE '!'", [["1"], ["2"], ["4"], ["6"]]),
        ("label LIKE ''", [["6"]]),
        ("label NOT LIKE ''", [["1"], ["2"], ["3"], ["4"]]),
        ("label LIKE '%'", [["1"], ["2"], ["3"], ["4"], ["6"]]),
        ("label NOT LIKE '%'", []),
    ):
        sql = f"{text_rows} WHERE {predicate} ORDER BY id"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    cases = [
        (
            "values_default_columns",
            "SELECT v.column1,v.column2 FROM (VALUES (2,'b'),(1,NULL::TEXT)) AS v ORDER BY v.column1",
            [["1", None], ["2", "b"]],
        ),
        (
            "values_partial_column_alias",
            "SELECT v.k,v.column2 FROM (VALUES (2,'b'),(1,NULL::TEXT)) AS v(k) ORDER BY v.k",
            [["1", None], ["2", "b"]],
        ),
        (
            "values_quoted_column_aliases",
            'SELECT "V"."Order Key","V"."Label" FROM (VALUES (2,\'b\'),(1,NULL::TEXT)) '
            'AS "V"("Order Key","Label") ORDER BY "V"."Order Key"',
            [["1", None], ["2", "b"]],
        ),
        (
            "where_distinct_from",
            "SELECT id FROM (VALUES (1,1,1),(2,1,2),(3,NULL,1),(4,1,NULL),(5,NULL,NULL)) v(id,a,b) "
            "WHERE a IS DISTINCT FROM b ORDER BY id",
            [["2"], ["3"], ["4"]],
        ),
        (
            "where_not_distinct_from",
            "SELECT id FROM (VALUES (1,1,1),(2,1,2),(3,NULL,1),(4,1,NULL),(5,NULL,NULL)) v(id,a,b) "
            "WHERE a IS NOT DISTINCT FROM b ORDER BY id",
            [["1"], ["5"]],
        ),
        ("sort_ascending", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id ASC", [["0"], ["1"], ["2"]]),
        ("sort_descending", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id DESC", [["2"], ["1"], ["0"]]),
        ("nulls_default_ascending", "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount", [["1"], ["2"], [None]]),
        ("nulls_default_descending", "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount DESC", [[None], ["2"], ["1"]]),
        ("nulls_first_ascending", "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount ASC NULLS FIRST", [[None], ["1"], ["2"]]),
        ("nulls_last_ascending", "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount ASC NULLS LAST", [["1"], ["2"], [None]]),
        ("nulls_first_descending", "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount DESC NULLS FIRST", [[None], ["2"], ["1"]]),
        ("nulls_last_descending", "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount DESC NULLS LAST", [["2"], ["1"], [None]]),
        ("sort_by_alias", "SELECT user_id AS \"Key\" FROM orders WHERE user_id<3 ORDER BY \"Key\" DESC", [["2"], ["1"], ["0"]]),
        (
            "sort_using_less_than",
            "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount USING < NULLS FIRST",
            [[None], ["1"], ["2"]],
        ),
        (
            "sort_using_greater_than",
            "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount USING > NULLS LAST",
            [["2"], ["1"], [None]],
        ),
        (
            "sort_using_qualified_less_than",
            "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount USING OPERATOR(pg_catalog.<)",
            [["1"], ["2"], [None]],
        ),
        (
            "sort_using_qualified_greater_than",
            "SELECT amount FROM orders WHERE user_id<3 ORDER BY amount USING OPERATOR(pg_catalog.>)",
            [[None], ["2"], ["1"]],
        ),
        (
            "qualified_binary_operator",
            "SELECT user_id OPERATOR(pg_catalog.+) 2 FROM orders WHERE user_id=1",
            [["3"]],
        ),
        (
            "qualified_prefix_operator",
            "SELECT OPERATOR(pg_catalog.-) user_id FROM orders WHERE user_id=1",
            [["-1"]],
        ),
        (
            "qualified_comparison_operator",
            "SELECT user_id FROM orders WHERE user_id OPERATOR(pg_catalog.=) 1",
            [["1"]],
        ),
        (
            "like_with_escape_column",
            "SELECT s LIKE p ESCAPE e,s NOT LIKE p ESCAPE e "
            "FROM (VALUES (1,'a_b','a!_b','!'),(2,'axb','a!_b','!'),"
            "(3,'a!xb','a!_b',''),(4,'a_b','a!_b',NULL)) v(k,s,p,e) ORDER BY k",
            [["t", "f"], ["f", "t"], ["t", "f"], [None, None]],
        ),
        ("sort_by_ordinal", "SELECT user_id,amount FROM orders WHERE user_id<3 ORDER BY 2 DESC NULLS LAST", [["2", "2"], ["1", "1"], ["0", None]]),
        (
            "sort_by_two_ordinals",
            "SELECT payload AS p,k AS key FROM (VALUES (1,10),(2,10),(3,20),(4,NULL::INTEGER)) v(payload,k) "
            "ORDER BY 2 ASC NULLS LAST,1 DESC",
            [["2", "10"], ["1", "10"], ["3", "20"], ["4", None]],
        ),
        (
            "sort_by_two_ordinals_nulls_first",
            "SELECT payload AS p,k AS key FROM (VALUES (1,10),(2,10),(3,20),(4,NULL::INTEGER)) v(payload,k) "
            "ORDER BY 2 DESC NULLS FIRST,1 ASC",
            [["4", None], ["3", "20"], ["1", "10"], ["2", "10"]],
        ),
        ("sort_by_hidden_key", "SELECT amount FROM orders WHERE user_id<3 ORDER BY user_id DESC", [["2"], ["1"], [None]]),
        ("sort_by_output_name", "SELECT 2-user_id AS user_id,amount FROM orders WHERE user_id<3 ORDER BY user_id", [["0", "2"], ["1", "1"], ["2", None]]),
        ("sort_by_expression", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY 2-user_id", [["2"], ["1"], ["0"]]),
        (
            "sort_mixed_directions",
            "SELECT a,b FROM (VALUES (1,2),(2,1),(1,NULL::INTEGER),(2,3),(1,1)) v(a,b) "
            "ORDER BY a ASC,b DESC NULLS LAST",
            [["1", "2"], ["1", "1"], ["1", None], ["2", "3"], ["2", "1"]],
        ),
        (
            "sort_secondary_nulls_first",
            "SELECT a,b FROM (VALUES (1,2),(2,1),(1,NULL::INTEGER),(2,3),(1,1)) v(a,b) "
            "ORDER BY a DESC,b ASC NULLS FIRST",
            [["2", "1"], ["2", "3"], ["1", None], ["1", "1"], ["1", "2"]],
        ),
        *(
            (
                f"sort_null_primary_key_{placement.lower()}",
                "SELECT a,b FROM (VALUES (NULL::INTEGER,1),(1,2),(NULL,3),(1,4)) v(a,b) "
                f"ORDER BY a NULLS {placement},b DESC",
                expected,
            )
            for placement, expected in (
                ("FIRST", [[None, "3"], [None, "1"], ["1", "4"], ["1", "2"]]),
                ("LAST", [["1", "4"], ["1", "2"], [None, "3"], [None, "1"]]),
            )
        ),
        *(
            (
                f"sort_{kind}_{direction.lower()}",
                f"SELECT id FROM (VALUES {values}) v(id,x) ORDER BY x {direction}",
                [[key] for key in expected],
            )
            for kind, values, ascending in (
                (
                    "text",
                    "(1,'你好!'::TEXT),(2,NULL),(3,''),(4,'你好'),(5,'a'),(6,'Z')",
                    ("3", "6", "5", "4", "1", "2"),
                ),
                *(
                    (kind.lower().replace(" ", "_"),
                     f"(1,CAST({high} AS {kind})),(2,NULL),(3,CAST({low} AS {kind}))",
                     ("3", "1", "2"))
                    for kind, low, high in (
                        ("SMALLINT", "-32768", "32767"),
                        ("INTEGER", "-2147483648", "2147483647"),
                        ("BIGINT", "9007199254740992", "9007199254740993"),
                        ("NUMERIC(12,2)", "-0.02", "-0.01"),
                        ("REAL", "-0.5", "0.25"),
                        ("DOUBLE PRECISION", "-0.5", "-0.25"),
                    )
                ),
                ("boolean", "(1,TRUE),(2,NULL::BOOLEAN),(3,FALSE)", ("3", "1", "2")),
                ("bytea", r"(1,'\x00ff'::BYTEA),(2,NULL),(3,'\x'),(4,'\x00')", ("3", "4", "1", "2")),
                ("date", "(1,DATE '2024-03-01'),(2,NULL),(3,DATE '2024-02-29')", ("3", "1", "2")),
                ("time", "(1,TIME '00:00:00.000002'),(2,NULL),(3,TIME '00:00:00.000001')", ("3", "1", "2")),
                (
                    "timestamp",
                    "(1,TIMESTAMP '1970-01-01 00:00:00'),(2,NULL),(3,TIMESTAMP '1969-12-31 23:59:59.999999')",
                    ("3", "1", "2"),
                ),
                (
                    "timestamptz",
                    "(1,TIMESTAMPTZ '2024-03-01 00:00:00+00'),(2,NULL),(3,TIMESTAMPTZ '2024-03-01 00:30:00+01')",
                    ("3", "1", "2"),
                ),
                (
                    "uuid",
                    "(1,UUID '00000000-0000-0000-0000-000000000002'),(2,NULL),"
                    "(3,UUID '00000000-0000-0000-0000-000000000001')",
                    ("3", "1", "2"),
                ),
            )
            for direction, expected in (("ASC", ascending), ("DESC", tuple(reversed(ascending))))
        ),
        ("sort_text_c", "SELECT x FROM (VALUES ('a'::TEXT),('Z'),('你好')) AS v(x) ORDER BY x", [["Z"], ["a"], ["你好"]]),
        ("limit", "SELECT user_id FROM orders ORDER BY user_id LIMIT 2", [["0"], ["1"]]),
        ("limit_zero", "SELECT user_id FROM orders ORDER BY user_id LIMIT 0", []),
        ("limit_above_cardinality", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id LIMIT 4", [["0"], ["1"], ["2"]]),
        ("limit_all", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id LIMIT ALL", [["0"], ["1"], ["2"]]),
        ("limit_null", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id LIMIT NULL", [["0"], ["1"], ["2"]]),
        ("offset", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET 1", [["1"], ["2"]]),
        ("offset_zero", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET 0", [["0"], ["1"], ["2"]]),
        ("offset_null", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET NULL", [["0"], ["1"], ["2"]]),
        ("offset_at_end", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET 3 ROWS", []),
        ("offset_past_end", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET 4 ROWS", []),
        ("offset_fetch_next", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET 1 ROWS FETCH NEXT 1 ROW ONLY", [["1"]]),
        (
            "offset_singular_row",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET 1 ROW",
            [["1"], ["2"]],
        ),
        (
            "fetch_then_offset",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH NEXT 1 ROW ONLY OFFSET 1 ROW",
            [["1"]],
        ),
        (
            "fetch_above_cardinality",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH NEXT 4 ROWS ONLY",
            [["0"], ["1"], ["2"]],
        ),
        ("fetch_zero", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH FIRST 0 ROWS ONLY", []),
        ("fetch_first", "SELECT user_id FROM orders ORDER BY user_id FETCH FIRST ROW ONLY", [["0"]]),
        ("fetch_next_default_count", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH NEXT ROW ONLY", [["0"]]),
        ("fetch_first_multiple", "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH FIRST 2 ROWS ONLY", [["0"], ["1"]]),
        (
            "fetch_count_expression",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH FIRST (1+1) ROWS ONLY",
            [["0"], ["1"]],
        ),
        (
            "fetch_null_count",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id FETCH FIRST (NULL::bigint) ROWS ONLY",
            [["0"], ["1"], ["2"]],
        ),
        (
            "limit_all",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id LIMIT ALL",
            [["0"], ["1"], ["2"]],
        ),
        (
            "offset_null",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET NULL::bigint",
            [["0"], ["1"], ["2"]],
        ),
        (
            "offset_expression",
            "SELECT user_id FROM orders WHERE user_id<3 ORDER BY user_id OFFSET (1+1) ROWS",
            [["2"]],
        ),
        ("fetch_with_ties", "SELECT amount FROM orders WHERE user_id<16 ORDER BY amount NULLS FIRST FETCH FIRST ROW WITH TIES", [[None], [None], [None]]),
        ("fetch_with_ties_after_offset", "SELECT amount FROM orders WHERE user_id<16 ORDER BY amount NULLS FIRST OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES", [[None], [None]]),
        *(
            (
                f"fetch_with_ties_two_keys_{offset}",
                "SELECT a,b FROM (VALUES (1,1),(1,1),(1,2),(2,1)) v(a,b) "
                f"ORDER BY a,b OFFSET {offset} ROWS FETCH NEXT 1 ROW WITH TIES",
                expected,
            )
            for offset, expected in (
                (0, [["1", "1"], ["1", "1"]]),
                (1, [["1", "1"]]),
                (2, [["1", "2"]]),
            )
        ),
        ("distinct", "SELECT DISTINCT x FROM (VALUES (1),(1),(2)) v(x) ORDER BY x", [["1"], ["2"]]),
        (
            "distinct_null",
            "SELECT DISTINCT x FROM (VALUES (1),(1),(NULL::INTEGER),(NULL)) v(x) ORDER BY x NULLS LAST",
            [["1"], [None]],
        ),
        (
            "select_all",
            "SELECT ALL x FROM (VALUES (1),(1),(NULL::INTEGER),(NULL)) v(x) ORDER BY x NULLS LAST",
            [["1"], ["1"], [None], [None]],
        ),
        ("distinct_on", "SELECT DISTINCT ON (label) label,id FROM business.items WHERE id<3 ORDER BY label NULLS FIRST,id DESC", [[None, "0"], ["你好", "2"]]),
        (
            "distinct_on_ascending_tiebreaker",
            "SELECT DISTINCT ON (label) label,id FROM business.items WHERE id<3 ORDER BY label NULLS FIRST,id ASC",
            [[None, "0"], ["你好", "1"]],
        ),
        (
            "distinct_on_nulls_last",
            "SELECT DISTINCT ON (label) label,id FROM business.items WHERE id<3 ORDER BY label NULLS LAST,id DESC",
            [["你好", "2"], [None, "0"]],
        ),
        (
            "distinct_on_two_keys",
            "SELECT DISTINCT ON (a,b) a,b,payload "
            "FROM (VALUES (1,10,1),(1,10,2),(1,20,3),(2,10,4),"
            "(1,NULL::INTEGER,5),(1,NULL,6)) v(a,b,payload) "
            "ORDER BY a,b NULLS LAST,payload DESC",
            [["1", "10", "2"], ["1", "20", "3"], ["1", None, "6"], ["2", "10", "4"]],
        ),
        (
            "distinct_on_output_position",
            "SELECT DISTINCT ON (1) x AS key,payload FROM (VALUES (1,10),(1,20),(2,30)) v(x,payload) "
            "ORDER BY 1,payload DESC",
            [["1", "20"], ["2", "30"]],
        ),
        (
            "distinct_on_ordered_empty",
            "SELECT DISTINCT ON (label) label,id FROM business.items WHERE id<0 ORDER BY label,id DESC",
            [],
        ),
        ("select_star", "SELECT * FROM (VALUES (1,2)) v(a,b)", [["1", "2"]]),
        *(
            (
                f"relation_inheritance_syntax_{name}",
                f"SELECT id FROM {source} WHERE id<2 ORDER BY id",
                [["0"], ["1"]],
            )
            for name, source in (
                ("only", "ONLY business.items"),
                ("only_parenthesized", "ONLY (business.items)"),
                ("explicit_descendants", "business.items *"),
            )
        ),
        ("union", "SELECT 1 AS x UNION SELECT 1 ORDER BY x", [["1"]]),
        ("union_all", "SELECT 1 AS x UNION ALL SELECT 1 ORDER BY x", [["1"], ["1"]]),
        ("intersect", "SELECT x FROM (VALUES (1),(1),(2)) v(x) INTERSECT SELECT 1 ORDER BY x", [["1"]]),
        ("intersect_all", "SELECT x FROM (VALUES (1),(1),(1)) a(x) INTERSECT ALL SELECT x FROM (VALUES (1),(1)) b(x) ORDER BY x", [["1"], ["1"]]),
        ("except", "SELECT x FROM (VALUES (1),(1),(2)) v(x) EXCEPT SELECT 2 ORDER BY x", [["1"]]),
        ("except_all", "SELECT x FROM (VALUES (1),(1),(2)) v(x) EXCEPT ALL SELECT 1 ORDER BY x", [["1"], ["2"]]),
        (
            "union_all_branch_limit",
            "(SELECT x FROM (VALUES (1),(4)) v(x) ORDER BY x DESC LIMIT 1) "
            "UNION ALL SELECT 2 ORDER BY x",
            [["2"], ["4"]],
        ),
        (
            "union_all_result_limit",
            "SELECT x FROM (VALUES (1),(4)) v(x) UNION ALL SELECT 2 ORDER BY x LIMIT 1",
            [["1"]],
        ),
        ("set_intersect_precedence", "SELECT 1 AS x UNION SELECT 2 INTERSECT SELECT 2 ORDER BY x", [["1"], ["2"]]),
        ("set_intersect_parenthesized", "(SELECT 1 AS x UNION SELECT 2) INTERSECT SELECT 2 ORDER BY x", [["2"]]),
        ("set_except_left_associative", "SELECT 1 AS x UNION SELECT 2 EXCEPT SELECT 1 ORDER BY x", [["2"]]),
        ("set_except_parenthesized", "SELECT 1 AS x UNION (SELECT 2 EXCEPT SELECT 1) ORDER BY x", [["1"], ["2"]]),
        ("inner_join", "SELECT a.x,b.y FROM (VALUES (1),(2)) a(x) JOIN (VALUES (2),(3)) b(y) ON a.x=b.y", [["2", "2"]]),
        ("left_join", "SELECT a.x,b.y FROM (VALUES (1),(2)) a(x) LEFT JOIN (VALUES (2)) b(y) ON a.x=b.y ORDER BY a.x", [["1", None], ["2", "2"]]),
        ("right_join", "SELECT a.x,b.y FROM (VALUES (1)) a(x) RIGHT JOIN (VALUES (1),(2)) b(y) ON a.x=b.y ORDER BY b.y", [["1", "1"], [None, "2"]]),
        ("full_join", "SELECT a.x,b.y FROM (VALUES (1),(2)) a(x) FULL JOIN (VALUES (2),(3)) b(y) ON a.x=b.y ORDER BY a.x NULLS LAST", [["1", None], ["2", "2"], [None, "3"]]),
        *(
            (
                f"{syntax}_join_{label}",
                f"SELECT a.x,b.y FROM (SELECT 1 AS x WHERE {left}) a"
                f"{separator}(SELECT 2 AS y WHERE {right}) b",
                [],
            )
            for syntax, separator in (("cross", " CROSS JOIN "), ("comma", ", "))
            for label, left, right in (
                ("empty_left", "FALSE", "TRUE"),
                ("empty_right", "TRUE", "FALSE"),
                ("empty_both", "FALSE", "FALSE"),
            )
        ),
        ("cross_join", "SELECT a.x,b.y FROM (VALUES (1),(2)) a(x) CROSS JOIN (VALUES (3),(4)) b(y) ORDER BY a.x,b.y", [["1", "3"], ["1", "4"], ["2", "3"], ["2", "4"]]),
        (
            "comma_join",
            "SELECT a.x,b.y FROM (VALUES (1),(2)) a(x), (VALUES (3),(4)) b(y) ORDER BY a.x,b.y",
            [["1", "3"], ["1", "4"], ["2", "3"], ["2", "4"]],
        ),
        (
            "comma_join_with_filter",
            "SELECT a.x,b.y FROM (VALUES (1),(2)) a(x), (VALUES (2),(3)) b(y) WHERE a.x=b.y",
            [["2", "2"]],
        ),
        ("derived_table_without_alias",
         "SELECT k FROM (SELECT user_id AS k FROM orders WHERE user_id=1)",
         [["1"]]),
        ("derived_partial_alias_without_as",
         'SELECT v."Key",v.amount FROM (SELECT user_id,amount FROM orders WHERE user_id=1) v("Key")',
         [["1", "1"]]),
        ("derived_table", "SELECT x FROM (SELECT user_id AS x FROM orders WHERE user_id=1) v", [["1"]]),
        ("derived_without_alias",
         "SELECT x FROM (SELECT user_id AS x FROM orders WHERE user_id=1)", [["1"]]),
        ("derived_full_column_aliases",
         "SELECT v.k,v.n FROM (SELECT user_id,amount FROM orders WHERE user_id<2) AS v(k,n) ORDER BY k",
         [["0", None], ["1", "1"]]),
        ("derived_partial_column_aliases",
         "SELECT v.k,v.amount FROM (SELECT user_id,amount FROM orders WHERE user_id=1) AS v(k)",
         [["1", "1"]]),
        ("cte", "WITH v AS (SELECT user_id FROM orders WHERE user_id=1) SELECT user_id FROM v", [["1"]]),
        ("materialized_cte", "WITH v AS MATERIALIZED (SELECT user_id FROM orders WHERE user_id=1) SELECT user_id FROM v", [["1"]]),
        ("inline_cte", "WITH v AS NOT MATERIALIZED (SELECT user_id FROM orders WHERE user_id=1) SELECT user_id FROM v", [["1"]]),
        *(
            (
                f"recursive_cte_duplicate_{name}",
                "WITH RECURSIVE r(n) AS ("
                "VALUES (1::BIGINT),(1::BIGINT),(NULL::BIGINT),(NULL::BIGINT) "
                f"{union} SELECT n+1 FROM r WHERE n<2) SELECT n FROM r ORDER BY n NULLS LAST",
                None,
            )
            for name, union in (
                ("distinct", "UNION"), ("explicit_distinct", "UNION DISTINCT"), ("all", "UNION ALL"),
            )
        ),
        *(
            (
                f"recursive_cte_{name}_{anchor_name}",
                f"WITH RECURSIVE r(n) AS (SELECT 1::BIGINT {anchor_filter} "
                f"{union} SELECT n+1 FROM r WHERE n<1) SELECT n FROM r",
                [] if anchor_name == "empty" else [["1"]],
            )
            for name, union in (
                ("distinct", "UNION"), ("explicit_distinct", "UNION DISTINCT"), ("all", "UNION ALL"),
            )
            for anchor_name, anchor_filter in (("empty", "WHERE FALSE"), ("one", ""))
        ),
        *(
            (
                f"recursive_cte_cross_iteration_duplicates_{name}",
                "WITH RECURSIVE r(n) AS (VALUES (1::BIGINT),(2::BIGINT) "
                f"{union} SELECT n-1 FROM r WHERE n>0) SELECT n FROM r ORDER BY n",
                None,
            )
            for name, union in (
                ("distinct", "UNION"), ("explicit_distinct", "UNION DISTINCT"), ("all", "UNION ALL"),
            )
        ),
        *(
            (
                f"recursive_cte_two_columns_{name}",
                "WITH RECURSIVE r(step,payload) AS (VALUES (1::BIGINT,10::BIGINT) "
                f"{union} SELECT step+1,CASE WHEN step=1 THEN payload+1 END FROM r WHERE step<3) "
                "SELECT payload,step FROM r ORDER BY step",
                None,
            )
            for name, union in (("distinct", "UNION"), ("explicit_distinct", "UNION DISTINCT"), ("all", "UNION ALL"))
        ),
        *(
            (
                f"recursive_cte_descending_{name}",
                "WITH RECURSIVE r(n) AS (SELECT 2::BIGINT "
                f"{union} SELECT n-1 FROM r WHERE n>-2) SELECT n FROM r ORDER BY n",
                [["-2"], ["-1"], ["0"], ["1"], ["2"]],
            )
            for name, union in (("distinct", "UNION"), ("explicit_distinct", "UNION DISTINCT"), ("all", "UNION ALL"))
        ),
        *(
            (
                f"recursive_with_forward_reference_{name}",
                f"WITH RECURSIVE a(k) AS (SELECT k FROM b), b(k) AS {modifier}(VALUES (2),(1),(NULL::INTEGER)) "
                "SELECT k FROM a ORDER BY k NULLS LAST",
                [["1"], ["2"], [None]],
            )
            for name, modifier in (("default", ""), ("materialized", "MATERIALIZED "), ("inline", "NOT MATERIALIZED "))
        ),
        ("cte_column_aliases",
         "WITH v(k,n) AS (SELECT user_id,amount FROM orders WHERE user_id<2) SELECT k,n FROM v ORDER BY k",
         [["0", None], ["1", "1"]]),
        ("cte_partial_column_aliases",
         "WITH v(k) AS (SELECT user_id,amount FROM orders WHERE user_id=1) SELECT k,amount FROM v",
         [["1", "1"]]),
        ("cte_values_default_column_names",
         "WITH v AS (VALUES (2,10),(1,NULL::INTEGER)) SELECT v.column1,v.column2 FROM v ORDER BY v.column1",
         [["1", None], ["2", "10"]]),
        ("cte_values_partial_column_aliases",
         "WITH v(k) AS (VALUES (2,10),(1,NULL::INTEGER)) SELECT v.k,v.column2 FROM v ORDER BY v.k",
         [["1", None], ["2", "10"]]),
        ("cte_values_column_aliases",
         "WITH v(k,n) AS (VALUES (1,10),(2,NULL)) SELECT n,k FROM v ORDER BY k",
         [["10", "1"], [None, "2"]]),
        ("cte_values_quoted_aliases",
         'WITH "V"("Order Key") AS (VALUES (2,10),(1,NULL::INTEGER)) '
         'SELECT "V"."Order Key","V".column2 FROM "V" ORDER BY "V"."Order Key"',
         [["1", None], ["2", "10"]]),
        ("cte_values_materialized",
         "WITH v(k) AS MATERIALIZED (VALUES (1),(2)) SELECT k FROM v ORDER BY k",
         [["1"], ["2"]]),
        ("cte_values_not_materialized",
         "WITH v(k) AS NOT MATERIALIZED (VALUES (1),(2)) SELECT k FROM v ORDER BY k",
         [["1"], ["2"]]),
        ("cte_top_level_values",
         "WITH v(k) AS (SELECT user_id FROM orders WHERE user_id=1) "
         "VALUES ((SELECT k FROM v)), (2) ORDER BY 1",
         [["1"], ["2"]]),
        *(
            (
                f"cte_repeated_{mode}",
                f"WITH v(k) AS {modifier}(SELECT user_id FROM orders WHERE user_id<2) "
                "SELECT k FROM v UNION ALL SELECT k FROM v ORDER BY k",
                [["0"], ["0"], ["1"], ["1"]],
            )
            for mode, modifier in (
                ("default", ""), ("materialized", "MATERIALIZED "), ("inline", "NOT MATERIALIZED "),
            )
        ),
        ("cte_previous_definition",
         "WITH a(k) AS (SELECT user_id FROM orders WHERE user_id<2), b AS (SELECT k FROM a WHERE k=1) SELECT k FROM b",
         [["1"]]),
        ("cte_unused",
         "WITH unused AS (SELECT user_id FROM orders WHERE user_id<0) SELECT user_id FROM orders WHERE user_id=1",
         [["1"]]),
        *(
            (
                f"cte_unused_{label}",
                f"WITH unused(k) AS {modifier}(SELECT user_id FROM orders WHERE user_id<3) "
                "SELECT user_id FROM orders WHERE user_id=1",
                [["1"]],
            )
            for label, modifier in (
                ("default", ""), ("materialized", "MATERIALIZED "), ("inline", "NOT MATERIALIZED "),
            )
        ),
        ("recursive_keyword_without_self_reference",
         "WITH RECURSIVE v(k) AS (SELECT user_id FROM orders WHERE user_id<2) SELECT k FROM v ORDER BY k",
         [["0"], ["1"]]),
        *(
            (
                f"recursive_keyword_values_{label}",
                f"WITH RECURSIVE v(k,n) AS {modifier}(VALUES (2,10),(1,NULL::INTEGER)) "
                "SELECT k,n FROM v ORDER BY k",
                [["1", None], ["2", "10"]],
            )
            for label, modifier in (
                ("default", ""), ("materialized", "MATERIALIZED "), ("inline", "NOT MATERIALIZED "),
            )
        ),
        ("recursive_keyword_forward_reference",
         "WITH RECURSIVE first_cte AS (SELECT k FROM later_cte), "
         "later_cte(k) AS (SELECT user_id FROM orders WHERE user_id=1) SELECT k FROM first_cte",
         [["1"]]),
        ("nested_cte_shadowing", "WITH v AS (SELECT 1 AS x) SELECT x FROM v UNION ALL SELECT x FROM (WITH v AS (SELECT 2 AS x) SELECT x FROM v) s ORDER BY x", [["1"], ["2"]]),
        (
            "cte_quoted_case",
            'WITH "OrdersKey"(n) AS (VALUES (1)), OrdersKey(n) AS (VALUES (2)) '
            'SELECT n FROM "OrdersKey" UNION ALL SELECT n FROM OrdersKey ORDER BY n',
            [["1"], ["2"]],
        ),
        *(
            (
                f"cte_shadows_base_table_{name}",
                f"WITH orders(user_id) AS {modifier}(VALUES (9::BIGINT)) "
                "SELECT user_id FROM orders UNION ALL "
                "SELECT user_id FROM business.orders WHERE user_id=1 ORDER BY user_id",
                [["1"], ["9"]],
            )
            for name, modifier in (
                ("default", ""), ("materialized", "MATERIALIZED "), ("inline", "NOT MATERIALIZED "),
            )
        ),
        ("subquery_alias_shadowing", "SELECT o.user_id FROM orders o WHERE o.user_id=1 AND EXISTS (SELECT 1 FROM orders o WHERE o.user_id=2)", [["1"]]),
        (
            "null_and_value_membership_empty_subquery",
            "SELECT NULL::BIGINT IN (SELECT amount FROM orders WHERE user_id<0),"
            "NULL::BIGINT NOT IN (SELECT amount FROM orders WHERE user_id<0),"
            "1::BIGINT IN (SELECT amount FROM orders WHERE user_id<0),"
            "1::BIGINT NOT IN (SELECT amount FROM orders WHERE user_id<0)",
            [["f", "t", "f", "t"]],
        ),
        (
            "null_membership_nonempty_subquery",
            "SELECT NULL::BIGINT IN (SELECT amount FROM orders WHERE user_id=1),"
            "NULL::BIGINT NOT IN (SELECT amount FROM orders WHERE user_id=1),"
            "1::BIGINT IN (SELECT amount FROM orders WHERE user_id=0),"
            "1::BIGINT NOT IN (SELECT amount FROM orders WHERE user_id=0)",
            [[None, None, None, None]],
        ),
        ("scalar_subquery", "SELECT (SELECT amount FROM orders WHERE user_id=1) AS x", [["1"]]),
        ("scalar_subquery_empty", "SELECT (SELECT amount FROM orders WHERE user_id<0) AS x", [[None]]),
        ("scalar_subquery_one_null", "SELECT (SELECT amount FROM orders WHERE user_id=0) AS x", [[None]]),
        *(
            (
                f"where_scalar_subquery_{label}_{null_test.lower().replace(' ', '_')}",
                "SELECT user_id FROM orders WHERE user_id=1 AND "
                f"(SELECT amount FROM orders WHERE {predicate}) IS {null_test}",
                [["1"]] if retained else [],
            )
            for label, predicate, is_null in (
                ("zero_rows", "user_id<0", True),
                ("one_null", "user_id=0", True),
                ("one_value", "user_id=1", False),
            )
            for null_test, retained in (("NULL", is_null), ("NOT NULL", not is_null))
        ),
        *(
            (
                f"where_{operator.lower().replace(' ', '_')}_{label}",
                f"SELECT user_id FROM orders WHERE user_id=1 AND {operator} "
                f"(SELECT amount FROM orders WHERE {predicate})",
                [["1"]] if retained else [],
            )
            for label, predicate, exists in (
                ("zero_rows", "user_id<0", False), ("one_null", "user_id=0", True),
            )
            for operator, retained in (("EXISTS", exists), ("NOT EXISTS", not exists))
        ),
        (
            "where_scalar_subquery_value",
            "SELECT user_id FROM orders WHERE user_id<3 "
            "AND amount=(SELECT amount FROM orders WHERE user_id=1)",
            [["1"]],
        ),
        (
            "where_scalar_subquery_empty",
            "SELECT user_id FROM orders WHERE user_id<3 "
            "AND amount=(SELECT amount FROM orders WHERE user_id<0)",
            [],
        ),
        (
            "where_scalar_subquery_null_safe",
            "SELECT user_id FROM orders WHERE user_id<3 "
            "AND amount IS NOT DISTINCT FROM (SELECT amount FROM orders WHERE user_id=0)",
            [["0"]],
        ),
        (
            "repeated_correlated_scalar",
            "SELECT o.k,(SELECT i.v FROM (VALUES (1,10),(2,NULL::INTEGER)) i(k,v) WHERE i.k=o.k) AS one,"
            "(SELECT i.v FROM (VALUES (1,10),(2,NULL::INTEGER)) i(k,v) WHERE i.k=o.k) AS two "
            "FROM (VALUES (1),(2),(3),(1),(NULL::INTEGER)) o(k) ORDER BY o.k NULLS FIRST",
            [[None, None, None], ["1", "10", "10"], ["1", "10", "10"], ["2", None, None], ["3", None, None]],
        ),
        (
            "independent_correlated_scalar_same_label",
            "SELECT o.k,(SELECT i.v AS same_name FROM (VALUES (1,10)) i(k,v) WHERE i.k=o.k),"
            "(SELECT i.v AS same_name FROM (VALUES (1,20)) i(k,v) WHERE i.k=o.k) "
            "FROM (VALUES (1),(2)) o(k) ORDER BY o.k",
            [["1", "10", "20"], ["2", None, None]],
        ),
        (
            "repeated_correlated_count",
            "SELECT o.k,(SELECT count(*) FROM (VALUES (1),(1)) i(k) WHERE i.k=o.k),"
            "(SELECT count(*) FROM (VALUES (1),(1)) i(k) WHERE i.k=o.k) "
            "FROM (VALUES (1),(2),(NULL::INTEGER),(2)) o(k) ORDER BY o.k NULLS FIRST",
            [[None, "0", "0"], ["1", "2", "2"], ["2", "0", "0"], ["2", "0", "0"]],
        ),
        (
            "repeated_correlated_count_having",
            "SELECT o.k,(SELECT count(*) FROM (VALUES (1),(1)) i(k) WHERE i.k=o.k HAVING count(*)=0),"
            "(SELECT count(*) FROM (VALUES (1),(1)) i(k) WHERE i.k=o.k HAVING count(*)=0) "
            "FROM (VALUES (1),(2),(NULL::INTEGER),(2)) o(k) ORDER BY o.k NULLS FIRST",
            [[None, "0", "0"], ["1", None, None], ["2", "0", "0"], ["2", "0", "0"]],
        ),
        ("correlated_scalar", "SELECT (SELECT i.amount FROM orders i WHERE i.user_id=o.user_id) AS x FROM orders o WHERE o.user_id<3 ORDER BY o.user_id", [[None], ["1"], ["2"]]),
        (
            "correlated_scalar_count_rows",
            "SELECT o.user_id,(SELECT COUNT(*) FROM orders i WHERE i.user_id=o.user_id AND i.user_id<2) "
            "FROM orders o WHERE o.user_id<3 ORDER BY o.user_id",
            [["0", "1"], ["1", "1"], ["2", "0"]],
        ),
        (
            'retired_count_grouped',
            'SELECT o.k,(SELECT count(*) FROM (VALUES (1),(1),(NULL::INTEGER)) i(k) WHERE i.k=o.k GROUP BY i.k) FROM (VALUES (1),(2),(NULL::INTEGER),(2)) o(k) ORDER BY o.k NULLS FIRST',
            [[None, None], ['1', '2'], ['2', None], ['2', None]],
        ),
        (
            'retired_count_having',
            'SELECT o.k,(SELECT count(*) FROM (VALUES (1),(1),(NULL::INTEGER)) i(k) WHERE i.k=o.k HAVING count(*)=0) FROM (VALUES (1),(2),(NULL::INTEGER),(2)) o(k) ORDER BY o.k NULLS FIRST',
            [[None, '0'], ['1', None], ['2', '0'], ['2', '0']],
        ),
        (
            'retired_count_exists',
            'SELECT o.k FROM (VALUES (1),(2),(NULL::INTEGER),(2)) o(k) WHERE EXISTS (SELECT count(*) FROM (VALUES (1),(1),(NULL::INTEGER)) i(k) WHERE i.k=o.k HAVING count(*)=0) ORDER BY o.k NULLS FIRST',
            [[None], ['2'], ['2']],
        ),
        (
            'retired_count_in',
            'SELECT o.k FROM (VALUES (1),(2),(NULL::INTEGER),(2)) o(k) WHERE 0 IN (SELECT count(*) FROM (VALUES (1),(1),(NULL::INTEGER)) i(k) WHERE i.k=o.k) ORDER BY o.k NULLS FIRST',
            [[None], ['2'], ['2']],
        ),
        (
            "correlated_scalar_count_values",
            "SELECT o.user_id,(SELECT COUNT(i.amount) FROM orders i WHERE i.user_id=o.user_id AND i.user_id<2) "
            "FROM orders o WHERE o.user_id<3 ORDER BY o.user_id",
            [["0", "0"], ["1", "1"], ["2", "0"]],
        ),
        (
            "correlated_scalar_sum",
            "SELECT o.user_id,(SELECT SUM(i.amount) FROM orders i WHERE i.user_id=o.user_id AND i.user_id<2) "
            "FROM orders o WHERE o.user_id<3 ORDER BY o.user_id",
            [["0", None], ["1", "1"], ["2", None]],
        ),
        *(
            (
                f"correlated_scalar_{function.lower()}",
                f"SELECT o.user_id,(SELECT {function}(i.amount) FROM orders i "
                "WHERE i.user_id=o.user_id AND i.user_id<2) "
                "FROM orders o WHERE o.user_id<3 ORDER BY o.user_id",
                [["0", None], ["1", "1"], ["2", None]],
            )
            for function in ("MIN", "MAX")
        ),
        (
            "correlated_scalar_avg",
            "SELECT o.user_id,(SELECT AVG(i.amount::DOUBLE PRECISION) FROM orders i "
            "WHERE i.user_id=o.user_id AND i.user_id<2) "
            "FROM orders o WHERE o.user_id<3 ORDER BY o.user_id",
            [["0", None], ["1", "1"], ["2", None]],
        ),
        (
            "correlated_scalar_count_distinct",
            "SELECT a.k,(SELECT COUNT(DISTINCT b.v) "
            "FROM (VALUES (1,10),(1,10),(1,20),(1,NULL),(2,NULL)) b(k,v) WHERE b.k=a.k) "
            "FROM (VALUES (1),(2),(3)) a(k) ORDER BY a.k",
            [["1", "2"], ["2", "0"], ["3", "0"]],
        ),
        (
            "correlated_scalar_no_match",
            "SELECT o.user_id,(SELECT i.amount FROM orders i WHERE i.user_id=o.user_id AND i.user_id<2) "
            "FROM orders o WHERE o.user_id<3 ORDER BY o.user_id",
            [["0", None], ["1", "1"], ["2", None]],
        ),
        ("correlated_outer_value", "SELECT (SELECT o.user_id FROM orders i WHERE i.user_id=2) AS x FROM orders o WHERE o.user_id<3 ORDER BY o.user_id", [["0"], ["1"], ["2"]]),
        ("correlated_exists", "SELECT o.user_id FROM orders o WHERE o.user_id<3 AND EXISTS (SELECT 1 FROM orders i WHERE i.user_id=o.user_id AND i.amount IS NOT NULL) ORDER BY o.user_id", [["1"], ["2"]]),
        (
            "correlated_in",
            "SELECT a.id FROM (VALUES (1,1,1),(2,1,2),(3,2,2),(4,3,NULL)) a(id,g,x) "
            "WHERE a.x IN (SELECT b.x FROM (VALUES (1,1),(1,NULL),(2,1)) b(g,x) WHERE b.g=a.g) "
            "ORDER BY a.id",
            [["1"]],
        ),
        (
            "correlated_not_in",
            "SELECT a.id FROM (VALUES (1,1,1),(2,1,2),(3,2,2),(4,3,NULL)) a(id,g,x) "
            "WHERE a.x NOT IN (SELECT b.x FROM (VALUES (1,1),(1,NULL),(2,1)) b(g,x) WHERE b.g=a.g) "
            "ORDER BY a.id",
            [["3"], ["4"]],
        ),
        ("exists", "SELECT EXISTS(SELECT amount FROM orders WHERE user_id=1) AS x", [["t"]]),
        ("exists_empty", "SELECT EXISTS(SELECT amount FROM orders WHERE user_id<0) AS x", [["f"]]),
        ("not_exists", "SELECT NOT EXISTS(SELECT amount FROM orders WHERE user_id<0) AS x", [["t"]]),
        ("not_exists_value", "SELECT NOT EXISTS(SELECT amount FROM orders WHERE user_id=1) AS x", [["f"]]),
        ("not_exists_null", "SELECT NOT EXISTS(SELECT amount FROM orders WHERE user_id=0) AS x", [["f"]]),
        *(
            (
                f"where_subquery_{operator.lower().replace(' ', '_')}_{label}",
                "SELECT user_id FROM orders WHERE user_id<3 "
                f"AND amount {operator} (SELECT amount FROM orders WHERE {predicate}) ORDER BY user_id",
                [[key] for key in keys],
            )
            for label, predicate, in_keys, not_in_keys in (
                ("empty", "user_id<0", (), ("0", "1", "2")),
                ("null_row", "user_id=0", (), ()),
                ("value_row", "user_id=1", ("1",), ("2",)),
            )
            for operator, keys in (("IN", in_keys), ("NOT IN", not_in_keys))
        ),
        ("subquery_in", "SELECT user_id FROM orders WHERE user_id IN (SELECT user_id FROM orders WHERE user_id=2)", [["2"]]),
        ("subquery_not_in_null", "SELECT user_id FROM orders WHERE user_id<3 AND user_id NOT IN (SELECT amount FROM orders WHERE user_id=0)", []),
        ("subquery_any", "SELECT user_id FROM orders WHERE user_id<4 AND user_id>ANY (SELECT user_id FROM orders WHERE user_id IN (1,2)) ORDER BY user_id", [["2"], ["3"]]),
        ("subquery_all", "SELECT user_id FROM orders WHERE user_id<4 AND user_id>ALL (SELECT user_id FROM orders WHERE user_id IN (1,2))", [["3"]]),
        *(
            (
                f"where_quantified_{quantifier.lower()}_{outer_key}_{label}",
                f"SELECT user_id FROM orders WHERE user_id={outer_key} AND amount = {quantifier} "
                f"(SELECT amount FROM orders WHERE {predicate})",
                [[str(outer_key)]] if retained else [],
            )
            for outer_key in (0, 1)
            for quantifier in ("ANY", "SOME", "ALL")
            for label, predicate, retained in (
                ("empty", "user_id<0", quantifier == "ALL"),
                ("null_row", "user_id=0", False),
                ("value_row", "user_id=1", outer_key == 1),
            )
        ),
        ("subquery_some", "SELECT user_id FROM orders WHERE user_id<4 AND user_id=SOME (SELECT user_id FROM orders WHERE user_id=2)", [["2"]]),
        (
            "row_in_subquery_with_null",
            "SELECT (a,b) IN (SELECT x,y FROM (VALUES (1,10),(2,NULL::INTEGER)) AS rhs(x,y)), "
            "(a,b) NOT IN (SELECT x,y FROM (VALUES (1,10),(2,NULL::INTEGER)) AS rhs(x,y)) "
            "FROM (VALUES (1,1,10),(2,2,10),(3,3,10),(4,NULL::INTEGER,10)) AS lhs(id,a,b) ORDER BY id",
            [["t", "f"], [None, None], ["f", "t"], [None, None]],
        ),
        (
            "row_in_empty_subquery",
            "SELECT (a,b) IN (SELECT x,y FROM (VALUES (1,10)) AS rhs(x,y) WHERE FALSE), "
            "(a,b) NOT IN (SELECT x,y FROM (VALUES (1,10)) AS rhs(x,y) WHERE FALSE) "
            "FROM (VALUES (1,1,10),(2,NULL::INTEGER,10),(3,1,NULL::INTEGER),(4,NULL,NULL)) "
            "AS lhs(id,a,b) ORDER BY id",
            [["f", "t"], ["f", "t"], ["f", "t"], ["f", "t"]],
        ),
        ("subquery_any_null", "SELECT user_id=ANY (SELECT amount FROM orders WHERE user_id=0) FROM orders WHERE user_id=1", [[None]]),
        ("subquery_all_null", "SELECT user_id=ALL (SELECT amount FROM orders WHERE user_id=0) FROM orders WHERE user_id=1", [[None]]),
        ("join_using", "SELECT x FROM (VALUES (1),(2)) a(x) JOIN (VALUES (2),(3)) b(x) USING (x)", [["2"]]),
        *(
            (
                f"join_using_nullable_key_{kind.lower()}",
                "SELECT x,l,r FROM (VALUES (1,10),(NULL::INTEGER,11)) a(x,l) "
                f"{kind} JOIN (VALUES (1,20),(NULL::INTEGER,21)) b(x,r) USING (x) "
                "ORDER BY x NULLS LAST,l NULLS LAST,r",
                [["1", "10", "20"], *unmatched],
            )
            for kind, unmatched in (
                ("INNER", []),
                ("LEFT", [[None, "11", None]]),
                ("RIGHT", [[None, None, "21"]]),
                ("FULL", [[None, "11", None], [None, None, "21"]]),
            )
        ),
        *(
            (
                f"join_using_duplicate_key_{kind.lower()}",
                "SELECT x,l,r FROM (VALUES (1,10),(1,11),(2,12)) a(x,l) "
                f"{kind} JOIN (VALUES (1,20),(1,21),(3,22)) b(x,r) USING (x) ORDER BY x,l,r",
                [["1", "10", "20"], ["1", "10", "21"], ["1", "11", "20"], ["1", "11", "21"], *unmatched],
            )
            for kind, unmatched in (
                ("INNER", []),
                ("LEFT", [["2", "12", None]]),
                ("RIGHT", [["3", None, "22"]]),
                ("FULL", [["2", "12", None], ["3", None, "22"]]),
            )
        ),
        *(
            (
                f"join_using_{kind.lower()}_{label}",
                f"SELECT x,l,r FROM (SELECT 1 AS x,10 AS l WHERE {left}) a "
                f"{kind} JOIN (SELECT 2 AS x,20 AS r WHERE {right}) b USING (x)",
                expected,
            )
            for kind in ("INNER", "LEFT", "RIGHT", "FULL")
            for label, left, right, expected in (
                ("empty_left", "FALSE", "TRUE", [["2", None, "20"]] if kind in ("RIGHT", "FULL") else []),
                ("empty_right", "TRUE", "FALSE", [["1", "10", None]] if kind in ("LEFT", "FULL") else []),
                ("empty_both", "FALSE", "FALSE", []),
            )
        ),
        (
            "full_join_using_two_keys",
            "SELECT * FROM (VALUES (1,10,100),(2,20,200)) a(k,tag,l) "
            "FULL JOIN (VALUES (1,10,101),(2,30,300)) b(k,tag,r) USING (tag,k) ORDER BY tag,k",
            [["10", "1", "100", "101"], ["20", "2", "200", None], ["30", "2", None, "300"]],
        ),
        ("natural_join", "SELECT * FROM (VALUES (1,10),(2,20)) a(x,left_value) NATURAL JOIN (VALUES (2,200),(3,300)) b(x,right_value)", [["2", "20", "200"]]),
        *(
            (
                f"natural_{kind.lower()}_two_common_columns",
                "SELECT * FROM (VALUES (1,10,100),(1,20,200),(2,NULL::INTEGER,300)) a(k,tag,l) "
                f"NATURAL {kind} JOIN (VALUES (10,1,101),(30,1,301),(NULL::INTEGER,2,302)) b(tag,k,r) "
                "ORDER BY k,tag NULLS LAST,l NULLS LAST",
                [["1", "10", "100", "101"], *unmatched],
            )
            for kind, unmatched in (
                ("INNER", []),
                ("LEFT", [["1", "20", "200", None], ["2", None, "300", None]]),
                ("RIGHT", [["1", "30", None, "301"], ["2", None, None, "302"]]),
                ("FULL", [
                    ["1", "20", "200", None], ["1", "30", None, "301"],
                    ["2", None, "300", None], ["2", None, None, "302"],
                ]),
            )
        ),
        (
            "natural_join_without_common_columns",
            "SELECT * FROM (VALUES (1),(2)) a(x) NATURAL JOIN (VALUES (3),(4)) b(y) ORDER BY x,y",
            [["1", "3"], ["1", "4"], ["2", "3"], ["2", "4"]],
        ),
        *(
            (
                f"natural_{kind.lower()}_without_common_columns_{label}",
                f"SELECT * FROM (SELECT 1 AS x WHERE {left}) a "
                f"NATURAL {kind} JOIN (SELECT 2 AS y WHERE {right}) b",
                expected,
            )
            for kind in ("INNER", "LEFT", "RIGHT", "FULL")
            for label, left, right, expected in (
                ("both_present", "TRUE", "TRUE", [["1", "2"]]),
                ("left_empty", "FALSE", "TRUE", [[None, "2"]] if kind in ("RIGHT", "FULL") else []),
                ("right_empty", "TRUE", "FALSE", [["1", None]] if kind in ("LEFT", "FULL") else []),
                ("both_empty", "FALSE", "FALSE", []),
            )
        ),
        (
            "natural_left_join",
            "SELECT * FROM (VALUES (1,10),(2,20)) a(x,left_value) "
            "NATURAL LEFT OUTER JOIN (VALUES (2,200),(3,300)) b(x,right_value) ORDER BY x",
            [["1", "10", None], ["2", "20", "200"]],
        ),
        (
            "natural_right_join",
            "SELECT * FROM (VALUES (1,10),(2,20)) a(x,left_value) "
            "NATURAL RIGHT OUTER JOIN (VALUES (2,200),(3,300)) b(x,right_value) ORDER BY x",
            [["2", "20", "200"], ["3", None, "300"]],
        ),
        (
            "natural_full_join",
            "SELECT * FROM (VALUES (1,10),(2,20)) a(x,left_value) "
            "NATURAL FULL OUTER JOIN (VALUES (2,200),(3,300)) b(x,right_value) ORDER BY x",
            [["1", "10", None], ["2", "20", "200"], ["3", None, "300"]],
        ),
        ("full_join_using", "SELECT * FROM (VALUES (1,10),(2,20)) a(x,left_value) FULL JOIN (VALUES (2,200),(3,300)) b(x,right_value) USING (x) ORDER BY x", [["1", "10", None], ["2", "20", "200"], ["3", None, "300"]]),
        *(
            (
                f"qualified_using_{kind.lower()}",
                "SELECT merged.x AS merged_key,a.x AS left_key,b.x AS right_key "
                f"FROM (VALUES (1),(2)) a(x) {kind} JOIN (VALUES (2),(3)) b(x) "
                "USING (x) AS merged ORDER BY merged_key",
                expected,
            )
            for kind, expected in (
                ("INNER", [["2", "2", "2"]]),
                ("LEFT", [["1", "1", None], ["2", "2", "2"]]),
                ("RIGHT", [["2", "2", "2"], ["3", None, "3"]]),
                ("FULL", [["1", "1", None], ["2", "2", "2"], ["3", None, "3"]]),
            )
        ),
        (
            "join_using_alias_star",
            "SELECT merged.*,a.payload AS left_value,b.payload AS right_value "
            "FROM (VALUES (1,2,10)) a(x,y,payload) "
            "JOIN (VALUES (2,1,20)) b(y,x,payload) USING (y,x) AS merged",
            [["2", "1", "10", "20"]],
        ),
        ("join_using_alias", "SELECT merged.x FROM (VALUES (1),(2)) a(x) JOIN (VALUES (2),(3)) b(x) USING (x) AS merged", [["2"]]),
        (
            "join_result_full_alias",
            "SELECT j.* FROM ((VALUES (1,10),(2,20)) a(x,l) "
            "FULL JOIN (VALUES (2,200),(3,300)) b(x,r) USING (x)) AS j(k,lv,rv) ORDER BY j.k",
            [["1", "10", None], ["2", "20", "200"], ["3", None, "300"]],
        ),
        (
            "join_result_partial_alias",
            "SELECT j.k,j.l,j.r FROM ((VALUES (1,10),(2,20)) a(x,l) "
            "FULL JOIN (VALUES (2,200),(3,300)) b(x,r) USING (x)) AS j(k) ORDER BY j.k",
            [["1", "10", None], ["2", "20", "200"], ["3", None, "300"]],
        ),
        ("join_empty_right", "SELECT a.user_id,b.amount FROM orders a LEFT JOIN orders b ON a.user_id=b.user_id AND b.user_id<0 WHERE a.user_id=1", [["1", None]]),
        ("join_null_safe_key", "SELECT a.user_id,b.user_id AS other_id FROM orders a JOIN orders b ON a.amount IS NOT DISTINCT FROM b.amount WHERE a.user_id=0 AND b.user_id=7", [["0", "7"]]),
        ("count_rows", "SELECT COUNT(*) FROM orders WHERE user_id<3", [["3"]]),
        ("count_values", "SELECT COUNT(amount) FROM orders WHERE user_id<3", [["2"]]),
        ("group_by", "SELECT x,COUNT(*) FROM (VALUES (1),(1),(2)) v(x) GROUP BY x ORDER BY x", [["1", "2"], ["2", "1"]]),
        (
            "group_by_two_keys",
            "SELECT a,b,COUNT(*) FROM (VALUES (1,10),(1,10),(1,20),(2,10),"
            "(1,NULL::INTEGER),(1,NULL),(NULL,10),(NULL,NULL)) v(a,b) "
            "GROUP BY a,b ORDER BY a NULLS LAST,b NULLS LAST",
            [["1", "10", "2"], ["1", "20", "1"], ["1", None, "2"],
             ["2", "10", "1"], [None, "10", "1"], [None, None, "1"]],
        ),
        (
            "group_by_without_aggregate",
            "SELECT x FROM (VALUES (1),(1),(NULL::INTEGER),(NULL)) v(x) GROUP BY x ORDER BY x",
            [["1"], [None]],
        ),
        (
            "having_without_group_by_keeps_group",
            "SELECT COUNT(*) FROM orders WHERE user_id<3 HAVING COUNT(*)=3",
            [["3"]],
        ),
        (
            "having_without_group_by_filters_group",
            "SELECT COUNT(*) FROM orders WHERE user_id<3 HAVING COUNT(*)>3",
            [],
        ),
        ("group_by_alias", "SELECT x%2 AS k,COUNT(*) FROM (VALUES (1),(1),(3),(2)) v(x) GROUP BY k ORDER BY k", [["0", "1"], ["1", "3"]]),
        *(
            (
                f"group_by_ordinary_{name}",
                "SELECT k,COUNT(*) FROM (VALUES (1),(1),(2),(NULL::INTEGER),(NULL)) AS v(k) "
                f"GROUP BY {modifier}k ORDER BY k NULLS LAST",
                [["1", "2"], ["2", "1"], [None, "2"]],
            )
            for name, modifier in (("default", ""), ("all", "ALL "), ("distinct", "DISTINCT "))
        ),
        (
            "group_by_quoted_output_alias",
            'SELECT x%2 AS "Group Key",COUNT(*) FROM (VALUES (1),(3),(2),(NULL::INTEGER)) v(x) '
            'GROUP BY "Group Key" ORDER BY "Group Key" NULLS LAST',
            [["0", "1"], ["1", "2"], [None, "1"]],
        ),
        (
            "group_by_qualified_source_name",
            "SELECT x%2 AS x,COUNT(*) AS n FROM (VALUES (1),(1),(3),(2)) v(x) GROUP BY v.x ORDER BY x,n",
            [["0", "1"], ["1", "1"], ["1", "2"]],
        ),
        ("group_by_ordinal", "SELECT x%2 AS k,COUNT(*) FROM (VALUES (1),(1),(3),(2)) v(x) GROUP BY 1 ORDER BY 1", [["0", "1"], ["1", "3"]]),
        (
            "group_by_two_ordinals",
            "SELECT COUNT(*) AS n,b AS second_key,a AS first_key "
            "FROM (VALUES (1,10),(1,10),(1,NULL::INTEGER),(2,10)) v(a,b) "
            "GROUP BY 3,2 ORDER BY first_key,second_key NULLS LAST",
            [["2", "10", "1"], ["1", None, "1"], ["1", "10", "2"]],
        ),
        ("group_by_expression", "SELECT x%2 AS k,COUNT(*) FROM (VALUES (1),(1),(3),(2)) v(x) GROUP BY x%2 ORDER BY k", [["0", "1"], ["1", "3"]]),
        ("group_by_source_name", "SELECT x%2 AS x,COUNT(*) AS n FROM (VALUES (1),(1),(3),(2)) v(x) GROUP BY x ORDER BY x,n", [["0", "1"], ["1", "1"], ["1", "2"]]),
        ("having", "SELECT x FROM (VALUES (1),(1),(2)) v(x) GROUP BY x HAVING COUNT(*)>1", [["1"]]),
        *(
            (
                f"having_boolean_aggregate_{test.lower().replace(' ', '_')}",
                "SELECT k FROM (VALUES (1,TRUE),(2,FALSE),(3,NULL)) t(k,v) "
                f"GROUP BY k HAVING BOOL_OR(v) IS {test} ORDER BY k",
                [[key] for key in keys],
            )
            for test, keys in (
                ("TRUE", ("1",)), ("FALSE", ("2",)), ("UNKNOWN", ("3",)),
                ("NOT TRUE", ("2", "3")), ("NOT FALSE", ("1", "3")), ("NOT UNKNOWN", ("1", "2")),
            )
        ),
        (
            "having_nullable_aggregate",
            "SELECT k,MAX(v) FROM (VALUES (1,3),(2,-1),(3,NULL::INTEGER)) t(k,v) "
            "GROUP BY k HAVING MAX(v)>0 ORDER BY k",
            [["1", "3"]],
        ),
        (
            "having_nullable_aggregate_negated",
            "SELECT k,MAX(v) FROM (VALUES (1,3),(2,-1),(3,NULL::INTEGER)) t(k,v) "
            "GROUP BY k HAVING NOT (MAX(v)>0) ORDER BY k",
            [["2", "-1"]],
        ),
    ]
    # Existing native scalar execution errors use XX000; duplicate use must retain the row check.
    repeated_many = (
        "SELECT (SELECT i.v FROM (VALUES (1,10),(1,20)) i(k,v) WHERE i.k=o.k),"
        "(SELECT i.v FROM (VALUES (1,10),(1,20)) i(k,v) WHERE i.k=o.k) "
        "FROM (VALUES (1)) o(k)"
    )
    rows, errors, _, _ = client.query(repeated_many)
    assert not rows and errors and errors[0]['C'] == 'XX000' and 'more than one row' in errors[0]['M'].lower(), (
        'repeated_correlated_scalar_multiple_rows', rows, errors)
    assert query("SELECT 42") == [["42"]], 'session recovers after repeated scalar row error'
    for name, sql, expected in cases:
        if name.startswith("recursive_cte_") and expected is None:
            # These shapes can require loop execution. The terminating anchor
            # cases above still check their exact empty/single-row result.
            for statement in (sql, "EXPLAIN (FORMAT JSON) " + sql):
                rows, errors, _, _ = client.query(statement)
                assert not rows and len(errors) == 1 and errors[0]['C'] == '0A000' and (
                    'native CTE requires a resolved nonrecursive batch definition' in errors[0]['M']), (name,statement,rows,errors)
            continue
        columns = ()
        if name.startswith("join_using_") and (
            name.startswith(("join_using_nullable_key_", "join_using_duplicate_key_"))
            or name.endswith(("_empty_left", "_empty_right", "_empty_both"))
        ):
            columns = (b"x", b"l", b"r")
        elif name.startswith("natural_"):
            if name.endswith("two_common_columns"):
                columns = (b"k", b"tag", b"l", b"r")
            elif "without_common_columns" in name:
                columns = (b"x", b"y")
            else:
                columns = (b"x", b"left_value", b"right_value")
        if columns:
            tags = []
            actual, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and tags == [f"SELECT {len(expected)}"], (sql, errors, tags)
            assert description and struct.unpack_from("!H", description)[0] == len(columns), (sql, description)
            offset = 2
            for column in columns:
                end = description.index(b"\0", offset)
                assert description[offset:end] == column, (sql, description)
                assert struct.unpack_from("!I", description, end + 7)[0] == 23, (sql, description)
                offset = end + 19
        else:
            actual = query(sql)
        assert actual == expected, (name, sql, actual, expected)
    tied_source = 'SELECT x FROM (VALUES (1),(2),(2),(3)) AS v(x) ORDER BY x'
    for clause, expected in (
        ('FETCH FIRST 0 ROWS WITH TIES', []),
        ('FETCH FIRST (NULL::bigint) ROWS WITH TIES', ['1', '2', '2', '3']),
        ('OFFSET (NULL::bigint) ROWS FETCH NEXT 2 ROWS WITH TIES', ['1', '2', '2']),
        ('FETCH FIRST 1 ROW WITH TIES', ['1']),
        ('FETCH FIRST 2 ROWS WITH TIES', ['1', '2', '2']),
        ('FETCH FIRST 8 ROWS WITH TIES', ['1', '2', '2', '3']),
        ('OFFSET 4 ROWS FETCH NEXT 1 ROW WITH TIES', []),
    ):
        sql = f'{tied_source} {clause}'
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)
    descending_source = "SELECT x FROM (VALUES (1),(2),(2),(3),(NULL::INTEGER),(NULL)) AS v(x)"
    for ordering, page, expected in (
        ("DESC NULLS FIRST", "FETCH FIRST ROW WITH TIES", [None, None]),
        ("DESC NULLS LAST", "FETCH FIRST 2 ROWS WITH TIES", ["3", "2", "2"]),
        ("DESC NULLS LAST", "OFFSET 4 ROWS FETCH NEXT ROW WITH TIES", [None, None]),
        ("DESC NULLS LAST", "OFFSET 5 ROWS FETCH NEXT ROW WITH TIES", [None]),
    ):
        sql = f"{descending_source} ORDER BY x {ordering} {page}"
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)

    rhs = '(SELECT amount FROM orders WHERE user_id<2)'
    for operator, expected in (
        ('= ANY', [None, 't', None]),
        ('= SOME', [None, 't', None]),
        ('= ALL', [None, None, 'f']),
        ('<> ANY', [None, None, 't']),
        ('<> SOME', [None, None, 't']),
        ('<> ALL', [None, 'f', None]),
        ('> ANY', [None, None, 't']),
        ('> SOME', [None, None, 't']),
        ('> ALL', [None, 'f', None]),
        ('>= ANY', [None, 't', 't']),
        ('>= SOME', [None, 't', 't']),
        ('>= ALL', [None, None, None]),
        ('< ANY', [None, None, None]),
        ('< SOME', [None, None, None]),
        ('< ALL', [None, 'f', 'f']),
        ('<= ANY', [None, 't', None]),
        ('<= SOME', [None, 't', None]),
        ('<= ALL', [None, None, 'f']),
        ('IN', [None, 't', None]),
        ('NOT IN', [None, 'f', None]),
    ):
        sql = f'SELECT amount {operator} {rhs} FROM orders WHERE user_id<3 ORDER BY user_id'
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)
    assert query('SELECT EXISTS(SELECT amount FROM orders WHERE user_id=0)') == [['t']]

    empty_rhs = '(SELECT amount FROM orders WHERE user_id<0)'
    for quantifier, expected in (('ANY', 'f'), ('SOME', 'f'), ('ALL', 't')):
        for comparator in ('=', '<>', '<', '<=', '>', '>='):
            sql = (f'SELECT amount {comparator} {quantifier} {empty_rhs} '
                   'FROM orders WHERE user_id<2 ORDER BY user_id')
            actual = query(sql)
            assert actual == [[expected], [expected]], (sql, actual, expected)
    for operator, expected in (('IN', 'f'), ('NOT IN', 't')):
        sql = f'SELECT amount {operator} {empty_rhs} FROM orders WHERE user_id<2 ORDER BY user_id'
        actual = query(sql)
        assert actual == [[expected], [expected]], (sql, actual, expected)


def check_unordered_relations(query):
    # Without ORDER BY, assert valid rows and cardinality, not the selected row.
    source = " FROM (VALUES (1,10),(1,11),(2,20)) AS v(k,payload)"
    distinct = "SELECT DISTINCT ON (k) k,payload" + source
    actual = query(distinct)
    bag = Counter(map(tuple, actual))
    assert bag in (Counter({("1", "10"): 1, ("2", "20"): 1}),
                   Counter({("1", "11"): 1, ("2", "20"): 1})), (distinct, actual)

    nullable_source = " FROM (VALUES (1,10),(1,11),(NULL::INTEGER,20),(NULL,21)) AS v(k,payload)"
    sql = "SELECT DISTINCT ON (k) k,payload" + nullable_source
    actual = query(sql)
    assert Counter(row[0] for row in actual) == Counter({"1": 1, None: 1}), (sql, actual)
    allowed = {("1", "10"), ("1", "11"), (None, "20"), (None, "21")}
    assert set(map(tuple, actual)) <= allowed, (sql, actual)
    empty_sql = sql + " WHERE FALSE"
    assert query(empty_sql) == [], empty_sql

    source_rows = Counter({("1", "10"): 1, ("1", "11"): 1, ("2", "20"): 1})
    for clause, count in (("LIMIT 1", 1), ("OFFSET 1", 2), ("LIMIT 1 OFFSET 1", 1)):
        sql = "SELECT k,payload" + source + " " + clause
        actual = query(sql)
        assert len(actual) == count and not (Counter(map(tuple, actual)) - source_rows), (sql, actual)


def check_basic_non_equi_joins(query):
    left = "(VALUES (1),(3)) AS a(x)"
    right = "(VALUES (0),(2)) AS b(y)"
    for join, expected in (
        ("INNER", [["1", "2"]]),
        ("LEFT", [["1", "2"], ["3", None]]),
        ("RIGHT", [["1", "2"], [None, "0"]]),
        ("FULL", [["1", "2"], ["3", None], [None, "0"]]),
    ):
        sql = f"SELECT x,y FROM {left} {join} JOIN {right} ON x<y ORDER BY x NULLS LAST,y NULLS LAST"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    cartesian = [["1", "0"], ["1", "2"], ["3", "0"], ["3", "2"]]
    left_only = [["1", None], ["3", None]]
    right_only = [[None, "0"], [None, "2"]]
    for join, unmatched in (
        ("INNER", []),
        ("LEFT", left_only),
        ("RIGHT", right_only),
        ("FULL", left_only + right_only),
    ):
        for condition, expected in (("TRUE", cartesian), ("FALSE", unmatched), ("NULL", unmatched)):
            sql = (f"SELECT x,y FROM {left} {join} JOIN {right} ON {condition} "
                   "ORDER BY x NULLS LAST,y NULLS LAST")
            actual = query(sql)
            assert actual == expected, (sql, actual, expected)

    for quantifier, expected in (("EXISTS", [["1"]]), ("NOT EXISTS", [["3"]])):
        sql = f"SELECT x FROM {left} WHERE {quantifier} (SELECT 1 FROM {right} WHERE x<y)"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    outer_rows = "(VALUES (1),(1),(2),(2),(NULL::INTEGER)) AS a(k)"
    inner_rows = "(VALUES (1),(1),(NULL::INTEGER)) AS b(k)"
    for quantifier, expected in (
        ("EXISTS", [["1"], ["1"]]),
        ("NOT EXISTS", [["2"], ["2"], [None]]),
    ):
        sql = (f"SELECT a.k FROM {outer_rows} WHERE {quantifier} "
               f"(SELECT 1 FROM {inner_rows} WHERE a.k=b.k) ORDER BY a.k NULLS LAST")
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

def check_null_join_keys(query):
    for kind, retained in (
        ("LEFT", [["1", None], ["2", "2"]]),
        ("RIGHT", [["2", "2"], [None, "3"]]),
        ("FULL", [["1", None], ["2", "2"], [None, "3"]]),
    ):
        joined = f"FROM (VALUES (1),(2)) a(k) {kind} JOIN (VALUES (2),(3)) b(k) ON a.k=b.k"
        for predicate, expected in (("AND b.k<3", retained), ("WHERE b.k<3", [["2", "2"]])):
            sql = f"SELECT a.k AS left_key,b.k AS right_key {joined} {predicate} ORDER BY left_key NULLS LAST"
            actual = query(sql)
            assert actual == expected, (sql, actual, expected)

    left = '(VALUES (NULL::INTEGER,10),(1,11)) AS a(k,v)'
    right = '(VALUES (NULL::INTEGER,20),(1,21)) AS b(k,v)'
    matched = [['11', '21']]
    for join, unmatched in (
        ('INNER', []),
        ('LEFT', [['10', None]]),
        ('RIGHT', [[None, '20']]),
        ('FULL', [['10', None], [None, '20']]),
    ):
        for operator, expected in (
            ('=', matched + unmatched),
            ('IS NOT DISTINCT FROM', [['10', '20']] + matched),
        ):
            sql = f'SELECT a.v,b.v FROM {left} {join} JOIN {right} ON a.k {operator} b.k'
            actual = query(sql)
            assert Counter(map(tuple, actual)) == Counter(map(tuple, expected)), (sql, actual, expected)

    left = '(VALUES (1,10),(1,10),(2,11)) AS a(k,v)'
    right = '(VALUES (1,20),(1,20),(3,21)) AS b(k,v)'
    matched = [('10', '20')] * 4
    for join, unmatched in (
        ('INNER', []),
        ('LEFT', [('11', None)]),
        ('RIGHT', [(None, '21')]),
        ('FULL', [('11', None), (None, '21')]),
    ):
        sql = f'SELECT a.v,b.v FROM {left} {join} JOIN {right} ON a.k=b.k'
        actual = Counter(map(tuple, query(sql)))
        expected = Counter(matched + unmatched)
        assert actual == expected, (sql, actual, expected)


def check_empty_joins(query):
    one_row = 'SELECT user_id FROM orders WHERE user_id=1'
    no_rows = 'SELECT user_id FROM orders WHERE user_id<0'
    for join, left_empty, right_empty in (
        ('INNER JOIN', [], []),
        ('CROSS JOIN', [], []),
        ('LEFT JOIN', [], [['1', None]]),
        ('RIGHT JOIN', [[None, '1']], []),
        ('FULL JOIN', [[None, '1']], [['1', None]]),
    ):
        condition = '' if join == 'CROSS JOIN' else ' ON a.user_id=b.user_id'
        for left, right, expected in (
            (no_rows, one_row, left_empty),
            (one_row, no_rows, right_empty),
            (no_rows, no_rows, []),
        ):
            sql = f'SELECT a.user_id,b.user_id FROM ({left}) a {join} ({right}) b{condition}'
            assert query(sql) == expected, (sql, expected)


def check_basic_set_nulls(query):
    left = "SELECT x FROM (VALUES (NULL::INTEGER),(NULL),(1),(1),(2)) AS a(x)"
    right = "SELECT x FROM (VALUES (NULL::INTEGER),(1),(1),(3)) AS b(x)"
    for operation, expected in (
        ("UNION", [None, "1", "2", "3"]),
        ("UNION DISTINCT", [None, "1", "2", "3"]),
        ("UNION ALL", [None, None, None, "1", "1", "1", "1", "2", "3"]),
        ("INTERSECT", [None, "1"]),
        ("INTERSECT DISTINCT", [None, "1"]),
        ("INTERSECT ALL", [None, "1", "1"]),
        ("EXCEPT", ["2"]),
        ("EXCEPT DISTINCT", ["2"]),
        ("EXCEPT ALL", [None, "2"]),
    ):
        sql = f"{left} {operation} {right} ORDER BY x NULLS FIRST"
        actual = query(sql)
        assert actual == [[value] for value in expected], (sql, actual, expected)

        ordinal_sql = f"{left} {operation} {right} ORDER BY 1 DESC NULLS LAST"
        ordinal_rows = query(ordinal_sql)
        assert ordinal_rows == [[value] for value in reversed(expected)], (ordinal_sql, ordinal_rows, expected)

        page_sql = f"{sql} LIMIT 2 OFFSET 1"
        page = query(page_sql)
        assert page == [[value] for value in expected[1:3]], (page_sql, page, expected)

        for offset in (0, 1):
            ties_sql = f"{sql} OFFSET {offset} ROWS FETCH NEXT 1 ROW WITH TIES"
            remaining = expected[offset:]
            tied = remaining[:remaining.count(remaining[0])] if remaining else []
            assert query(ties_sql) == [[value] for value in tied], (ties_sql, tied)

    left_page = f"({left} ORDER BY x NULLS LAST LIMIT 2)"
    right_page = f"({right} ORDER BY x DESC NULLS LAST LIMIT 2)"
    for operation, expected in (
        ("UNION", ["1", "3"]),
        ("UNION DISTINCT", ["1", "3"]),
        ("UNION ALL", ["1", "1", "1", "3"]),
        ("INTERSECT", ["1"]),
        ("INTERSECT DISTINCT", ["1"]),
        ("INTERSECT ALL", ["1"]),
        ("EXCEPT", []),
        ("EXCEPT DISTINCT", []),
        ("EXCEPT ALL", ["1"]),
    ):
        sql = f"{left_page} {operation} {right_page} ORDER BY 1"
        assert query(sql) == [[value] for value in expected], (sql, expected)

    left_pairs = "SELECT * FROM (VALUES (1,10),(1,10),(1,10),(1,20),(2,NULL::INTEGER)) l(a,b)"
    right_pairs = "SELECT * FROM (VALUES (1,10),(1,10),(1,30),(2,NULL::INTEGER)) r(a,b)"
    for operation, expected in (
        ("UNION", [["1", "10"], ["1", "20"], ["1", "30"], ["2", None]]),
        ("UNION DISTINCT", [["1", "10"], ["1", "20"], ["1", "30"], ["2", None]]),
        ("UNION ALL", [["1", "10"]] * 5 + [["1", "20"], ["1", "30"], ["2", None], ["2", None]]),
        ("INTERSECT", [["1", "10"], ["2", None]]),
        ("INTERSECT DISTINCT", [["1", "10"], ["2", None]]),
        ("INTERSECT ALL", [["1", "10"], ["1", "10"], ["2", None]]),
        ("EXCEPT", [["1", "20"]]),
        ("EXCEPT DISTINCT", [["1", "20"]]),
        ("EXCEPT ALL", [["1", "10"], ["1", "20"]]),
    ):
        sql = f"{left_pairs} {operation} {right_pairs} ORDER BY a,b NULLS LAST"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

        ordinal_sql = f"{left_pairs} {operation} {right_pairs} ORDER BY 1 DESC,2 DESC NULLS FIRST"
        ordinal_rows = query(ordinal_sql)
        assert ordinal_rows == expected[::-1], (ordinal_sql, ordinal_rows, expected)

    empty = "SELECT x FROM (VALUES (0)) AS v(x) WHERE x<0"
    distinct = [None, "1", "2"]
    duplicates = [None, None, "1", "1", "2"]
    for operation, left_empty, right_empty in (
        ("UNION", distinct, distinct),
        ("UNION DISTINCT", distinct, distinct),
        ("UNION ALL", duplicates, duplicates),
        ("INTERSECT", [], []),
        ("INTERSECT DISTINCT", [], []),
        ("INTERSECT ALL", [], []),
        ("EXCEPT", [], distinct),
        ("EXCEPT DISTINCT", [], distinct),
        ("EXCEPT ALL", [], duplicates),
    ):
        for first, second, expected in (
            (empty, left, left_empty),
            (left, empty, right_empty),
            (empty, empty, []),
        ):
            sql = f"{first} {operation} {second} ORDER BY x NULLS FIRST"
            actual = query(sql)
            assert actual == [[value] for value in expected], (sql, actual, expected)


def check_basic_grouping_sets(query):
    cases = [
        *(
            (
                "SELECT amount,GROUPING(amount) AS g,COUNT(*) FROM orders "
                f"WHERE {predicate} GROUP BY {grouping} ORDER BY g,amount NULLS LAST",
                expected,
            )
            for grouping in ("ROLLUP(amount)", "CUBE(amount)", "GROUPING SETS ((amount),())")
            for predicate, expected in (
                ("user_id<2", [["1", "0", "1"], [None, "0", "1"], [None, "1", "2"]]),
                ("user_id<0", [[None, "1", "0"]]),
            )
        ),
        (
            "SELECT amount,GROUPING(amount) AS g,COUNT(*) FROM orders "
            "WHERE user_id=0 GROUP BY GROUPING SETS ((amount),(amount),()) ORDER BY g",
            [[None, "0", "1"], [None, "0", "1"], [None, "1", "1"]],
        ),
        (
            "SELECT amount,GROUPING(amount) AS g,COUNT(*) FROM orders "
            "WHERE user_id=0 GROUP BY ALL GROUPING SETS ((amount),(amount),()) ORDER BY g",
            [[None, "0", "1"], [None, "0", "1"], [None, "1", "1"]],
        ),
        (
            "SELECT amount,GROUPING(amount) AS g,COUNT(*) FROM orders "
            "WHERE user_id=0 GROUP BY DISTINCT GROUPING SETS ((amount),(amount),()) ORDER BY g",
            [[None, "0", "1"], [None, "1", "1"]],
        ),
        *(
            (
                "SELECT user_id,amount,GROUPING(user_id,amount) AS g,COUNT(*) FROM orders "
                f"WHERE user_id<2 GROUP BY {grouping} ORDER BY g,user_id",
                [
                    ["0", None, "0", "1"], ["1", "1", "0", "1"],
                    ["0", None, "1", "1"], ["1", None, "1", "1"], [None, None, "3", "2"],
                ],
            )
            for grouping in ("ROLLUP(user_id,amount)", "GROUPING SETS ((user_id,amount),(user_id),())")
        ),
        (
            "SELECT user_id,amount,GROUPING(user_id,amount) AS g,"
            "GROUPING(amount,user_id) AS reversed_g,COUNT(*) FROM orders "
            "WHERE user_id=0 GROUP BY CUBE(user_id,amount) ORDER BY g",
            [["0", None, "0", "0", "1"], ["0", None, "1", "2", "1"],
             [None, None, "2", "1", "1"], [None, None, "3", "3", "1"]],
        ),
        *(
            (
                "SELECT GROUPING(amount),COUNT(*),SUM(amount) FROM orders "
                f"WHERE user_id<0 GROUP BY {modifier}GROUPING SETS ((amount),(),())",
                [["1", "0", None]] * copies,
            )
            for modifier, copies in (("", 2), ("ALL ", 2), ("DISTINCT ", 1))
        ),
        (
            "SELECT COUNT(*),COUNT(amount),SUM(amount) FROM orders WHERE user_id<0 GROUP BY ()",
            [["0", "0", None]],
        ),
        (
            "SELECT COUNT(*),COUNT(amount),SUM(amount) FROM orders WHERE user_id<3 GROUP BY ()",
            [["3", "2", "3"]],
        ),
        (
            "SELECT amount,COUNT(*) FROM orders WHERE user_id<0 GROUP BY amount",
            [],
        ),
        *(
            (
                f"SELECT COUNT(*), SUM(amount) FROM orders WHERE {source} HAVING {predicate}",
                expected,
            )
            for source, predicate, expected in (
                ("user_id<0", "COUNT(*)=0", [["0", None]]),
                ("user_id<0", "COUNT(*)>0", []),
                ("user_id<0", "SUM(amount) IS NULL", [["0", None]]),
                ("user_id<0", "SUM(amount)>0", []),
                ("user_id<3", "SUM(amount)=3", [["3", "3"]]),
                ("user_id<3", "SUM(amount) IS NULL", []),
            )
        ),
        (
            "SELECT COUNT(*)+10 AS amount FROM orders WHERE user_id<3 "
            "GROUP BY amount HAVING amount>1",
            [["11"]],
        ),
        (
            "SELECT COUNT(*)+10 AS amount FROM orders WHERE user_id<3 "
            "GROUP BY amount HAVING amount IS NULL",
            [["11"]],
        ),
        (
            "SELECT amount AS grouped_value FROM orders WHERE user_id<3 "
            "GROUP BY amount HAVING amount>=1 ORDER BY grouped_value",
            [["1"], ["2"]],
        ),
        (
            "SELECT COUNT(*) FROM orders WHERE user_id<0 GROUP BY () HAVING COUNT(*)=0",
            [["0"]],
        ),
        (
            "SELECT COUNT(*) FROM orders WHERE user_id<0 GROUP BY () HAVING COUNT(*)>0",
            [],
        ),
    ]
    for sql, expected in cases:
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)


def run_relations(*, case, client, db, literal, query, root, typed, subcase=None):
    def relational_semantics():
        check_basic_relations(query, client)

    def unordered_relations():
        check_unordered_relations(query)

    def non_equi_joins():
        check_basic_non_equi_joins(query)

    def null_join_keys():
        check_null_join_keys(query)

    def empty_joins():
        check_empty_joins(query)

    def set_null_semantics():
        check_basic_set_nulls(query)

    def grouping_sets():
        check_basic_grouping_sets(query)

    def typed_set_operations():
        set_queries=[]
        for operation in ['INTERSECT','INTERSECT ALL','EXCEPT','EXCEPT ALL']:
            for left,right in [
                ('SELECT label,day FROM business.items WHERE id<10','SELECT label,day FROM business.items WHERE id<4'),
                ('SELECT price FROM business.money','SELECT price FROM business.money WHERE id<>2'),
                ('SELECT price FROM business.money WHERE id<0','SELECT price FROM business.money'),
                ('SELECT price FROM business.money','SELECT price FROM business.money WHERE id<0'),
                ('SELECT price FROM business.money WHERE id<0','SELECT price FROM business.money WHERE id<0'),
                ('SELECT wide,fraction FROM business.money','SELECT wide,fraction FROM business.money WHERE id<>2'),
                ('SELECT id FROM business.items WHERE id<4','SELECT id FROM business.money WHERE id<3'),
                ('SELECT price FROM business.money ORDER BY id DESC LIMIT 2','SELECT price FROM business.money ORDER BY id LIMIT 2'),
            ]:
                set_queries.append('SELECT * FROM (('+left+') '+operation+' ('+right+')) s ORDER BY 1 NULLS FIRST,2 NULLS FIRST' if 'label,day' in left or 'wide,fraction' in left else 'SELECT * FROM (('+left+') '+operation+' ('+right+')) s ORDER BY 1 NULLS FIRST LIMIT 10 OFFSET 0')
        set_queries.extend([
            'SELECT * FROM ((SELECT label FROM business.items INTERSECT SELECT label FROM business.items WHERE id<4) EXCEPT SELECT label FROM business.items WHERE id<1) s ORDER BY 1 NULLS FIRST',
            'SELECT * FROM ((SELECT price FROM business.money EXCEPT SELECT price FROM business.money WHERE id<2) UNION ALL SELECT price FROM business.money WHERE id=1) s ORDER BY 1 NULLS FIRST',
        ])
        # PG may choose a hash or sorted SetOp and reorder INTERSECT children.
        # Both translate to the same owned relation with semantic left/right.
        for hashagg in ['on','off']:
            query('SET enable_hashagg='+hashagg)
            for sql in set_queries:
                oracle=sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")
                expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
                actual=query(sql);assert actual==expected,(hashagg,sql,actual,expected)
        query('SET enable_hashagg=on')

    def outer_join_shapes():
        outer_queries=[
            'SELECT a.id AS a,b.id AS b,b.price FROM business.money a LEFT JOIN business.money b ON a.id=b.id AND b.price>0 ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON a.id=b.id AND b.id<2 WHERE b.id IS NULL OR a.id=1 ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id,1 AS literal,b.flag FROM business.money a LEFT JOIN (SELECT id,1 AS flag FROM business.money WHERE id=1) b ON a.id=b.id ORDER BY a.id',
            'SELECT a.id,b.flag FROM business.money a LEFT JOIN (SELECT id,1 AS flag FROM business.money WHERE id=1) b ON a.id=b.id ORDER BY a.id',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON a.price>b.price ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON CASE WHEN a.id=1 THEN NULL::BOOLEAN ELSE a.id=b.id END ORDER BY a.id,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a RIGHT JOIN business.money b ON a.id=b.id AND b.price>a.price+100000 ORDER BY b.id',
            'SELECT a.id AS a,b.id AS b FROM business.money a FULL JOIN business.money b ON a.id=b.id AND b.price>a.price+100000 ORDER BY a.id NULLS FIRST,b.id NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money WHERE id<2) a FULL JOIN business.money b ON a.id=b.id ORDER BY a.id NULLS FIRST,b.id NULLS FIRST',
            'SELECT a.id,a.flag AS aflag,b.flag AS bflag FROM (SELECT id,1 AS flag FROM business.money WHERE id<2) a FULL JOIN (SELECT id,2 AS flag FROM business.money WHERE id>1) b ON a.id=b.id ORDER BY a.id NULLS FIRST,b.flag NULLS FIRST',
            'SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN (SELECT id FROM business.money WHERE id<0) b ON a.id=b.id ORDER BY a.id',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money WHERE id<0) a FULL JOIN business.money b ON a.id=b.id ORDER BY b.id',
            'SELECT a.id AS a,b.id AS b FROM (SELECT id FROM business.money ORDER BY id DESC LIMIT 2) a LEFT JOIN (SELECT id FROM business.money ORDER BY id LIMIT 1) b ON a.id=b.id ORDER BY a.id LIMIT 2',
        ]
        outer_queries.extend([
            'SELECT a.id AS id FROM business.money a LEFT JOIN business.money b ON a.id=b.id AND b.price>0 WHERE b.id IS NULL ORDER BY a.id',
            'SELECT b.id AS id FROM business.money a RIGHT JOIN business.money b ON a.id=b.id AND a.price>0 WHERE a.id IS NULL ORDER BY b.id',
            'SELECT id,day+id AS after_day,day-id AS before_day FROM business.items ORDER BY id',
            'SELECT id,day+CASE WHEN active THEN id ELSE NULL::INTEGER END AS after_day FROM business.items ORDER BY id',
        ])
        for sql in outer_queries:
            expected=[[None if v is None else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")")).fetchall()]
            actual=query(sql);assert actual==expected,(sql,actual,expected)
        assert Counter(map(tuple,query('SELECT a.id AS a,b.id AS b FROM business.money a LEFT JOIN business.money b ON NULL')))==Counter([('1',None),('2',None),('3',None)])

    def nested_relations():
        operator_queries=[
            'SELECT s.id,s.x*1.5 AS product FROM (SELECT user_id AS id,CAST(1.2*2.4 AS NUMERIC(10,3)) AS x FROM orders WHERE user_id<3 ORDER BY user_id LIMIT 2) s ORDER BY s.id',
            'SELECT CASE s.x WHEN 1 THEN 7 ELSE 9 END AS chosen FROM (SELECT 2/2 AS x FROM orders WHERE user_id=1) s',
            'SELECT CASE s.x WHEN 1 THEN 7 ELSE 9 END AS chosen FROM (SELECT amount/2 AS x,user_id FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT s.x,s.y FROM (SELECT user_id,user_id+1 AS user_id FROM orders WHERE user_id<4) s(x,y) ORDER BY s.x',
            'WITH s AS NOT MATERIALIZED (SELECT user_id,amount FROM orders WHERE user_id<8) SELECT a.user_id FROM s a JOIN s b ON a.user_id=b.user_id ORDER BY a.user_id',
            'SELECT s.mean FROM (SELECT AVG(price) AS mean FROM business.money) s WHERE s.mean IS NOT NULL',
            'SELECT SUM(s.x) AS total,AVG(s.x) AS mean FROM (SELECT amount/3 AS x FROM orders WHERE user_id<8) s',
            'SELECT s.id,s.product*1.5 AS product FROM (SELECT id,price*1.5 AS product FROM business.money) s ORDER BY id',
            'SELECT CAST(s.x AS NUMERIC(20,3)) AS value FROM (SELECT amount/3 AS x,user_id FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT s.user_id,s.amount FROM (SELECT user_id,amount FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT s.id,s.product FROM (SELECT id,price*1.5 AS product FROM business.money ORDER BY price DESC NULLS FIRST,id LIMIT 3) s ORDER BY id',
            'SELECT s.user_id,s.mean FROM (SELECT user_id,AVG(amount) AS mean FROM orders GROUP BY user_id ORDER BY user_id DESC LIMIT 5) s WHERE s.mean IS NOT NULL ORDER BY user_id',
            'SELECT s.user_id FROM (SELECT user_id FROM orders ORDER BY user_id DESC LIMIT 9 OFFSET 2) s ORDER BY user_id LIMIT 3 OFFSET 1',
            'SELECT s.user_id FROM (SELECT user_id FROM orders ORDER BY user_id DESC LIMIT 0) s ORDER BY user_id',
            'SELECT a.user_id AS left_id,b.user_id AS right_id FROM (SELECT user_id,amount FROM orders ORDER BY user_id LIMIT 8) a JOIN (SELECT user_id,amount FROM orders ORDER BY user_id DESC LIMIT 1000) b ON a.user_id=b.user_id AND a.amount=b.amount ORDER BY a.user_id',
            'WITH s AS (SELECT user_id,amount FROM orders WHERE user_id<8) SELECT user_id,amount FROM s ORDER BY user_id',
            'WITH s AS (SELECT user_id,AVG(amount) AS mean FROM orders GROUP BY user_id ORDER BY user_id DESC LIMIT 5), t AS (SELECT user_id,mean/2 AS half FROM s) SELECT user_id,half FROM t ORDER BY user_id',
            'WITH s(x,y) AS (SELECT id,price FROM business.money) SELECT x,y FROM s ORDER BY x',
            'SELECT s.x,s.y FROM (SELECT id,price FROM business.money) s(x,y) ORDER BY s.x',
            'WITH s AS (SELECT user_id FROM orders WHERE user_id<4) SELECT t.user_id FROM (WITH s AS (SELECT user_id FROM orders WHERE user_id>1995) SELECT user_id FROM s) t ORDER BY user_id',
            'WITH s AS NOT MATERIALIZED (SELECT id,price*1.5 AS price FROM business.money) SELECT id,price FROM s ORDER BY id',
            'SELECT s.mean FROM (SELECT AVG(price) AS mean FROM business.money WHERE id>100) s',
            'SELECT s.x,s.x+1 AS y FROM (SELECT amount/3 AS x,user_id FROM orders WHERE user_id<8) s ORDER BY s.user_id',
            'SELECT user_id,amount IN (1,2,NULL) AS member,amount NOT IN (1,2,NULL) AS absent,NOT (amount>2) AS negated FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT user_id,user_id IN (amount,1,NULL) AS member FROM orders WHERE user_id<8 ORDER BY user_id',
            "SELECT id,NOT active AS negated,label IN ('你好','other',NULL) AS member FROM business.items ORDER BY id",
            "SELECT id,SUBSTRING(label,1,1) AS first,SUBSTRING(label,2) AS suffix,SUBSTRING(label,1,0) AS empty,CONCAT(label,',',label) AS joined FROM business.items ORDER BY id",
            "SELECT id,label LIKE '你_' AS matched,label NOT LIKE '你%' AS absent,CONCAT(label,'_%') LIKE '%!_!%' ESCAPE '!' AS escaped FROM business.items ORDER BY id",
            "SELECT id,CONCAT(label,NULL) AS joined,CONCAT(NULL,NULL) AS empty FROM business.items ORDER BY id",

            'SELECT user_id,amount FROM orders ORDER BY amount ASC NULLS FIRST,user_id DESC LIMIT 11 OFFSET 3',
            'SELECT user_id FROM orders ORDER BY user_id DESC LIMIT 0',
            'SELECT user_id FROM orders ORDER BY user_id LIMIT 5 OFFSET 2000',
            'SELECT id,price FROM business.money ORDER BY price DESC NULLS FIRST,id',
            'SELECT 1.2*2.4 AS constant FROM orders WHERE user_id=1',
            'SELECT CAST(1.2 AS NUMERIC(10,3)) AS constant FROM orders WHERE user_id=1',
            'SELECT user_id+2 AS plus,amount-3 AS minus,amount*2 AS product,amount/3 AS quotient FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT id,price*1.5 AS product,CAST(price AS DECIMAL(20,3)) AS widened,CAST(price AS DOUBLE PRECISION) AS floating FROM business.money ORDER BY id',
            'SELECT user_id,CASE WHEN amount IS NULL THEN CAST(NULL AS DOUBLE PRECISION) WHEN amount=0 THEN 0 ELSE amount/amount END AS chosen FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT CASE WHEN amount IS NULL THEN CAST(NULL AS DOUBLE PRECISION) ELSE amount END AS chosen FROM orders WHERE user_id<8 ORDER BY user_id',
            'SELECT CASE WHEN COUNT(*)>0 THEN COUNT(*) ELSE 0 END AS n FROM orders',
            'SELECT CASE id WHEN 1 THEN price WHEN 2 THEN -price ELSE CAST(NULL AS DECIMAL(18,2)) END AS chosen FROM business.money ORDER BY id',
            'SELECT AVG(amount) AS mean,SUM(amount+1) AS total FROM orders WHERE user_id<13',
            'SELECT AVG(price) AS mean FROM business.money',
            'SELECT value FROM business.floating ORDER BY value NULLS FIRST',
            'SELECT CAST(value AS BIGINT) AS rounded FROM business.floating ORDER BY value NULLS FIRST',
            'SELECT AVG(value) AS mean,SUM(value) AS total FROM business.floating',
            'SELECT CASE WHEN id<0 THEN wide+wide ELSE wide END AS chosen FROM business.money ORDER BY id',
            'SELECT user_id,CAST(user_id AS DOUBLE PRECISION)/(user_id-1) AS value FROM orders WHERE user_id<3 ORDER BY user_id',
            'SELECT AVG(price) AS mean FROM business.money WHERE id>10',
            'SELECT user_id,AVG(amount) AS mean FROM orders WHERE user_id<8 GROUP BY user_id HAVING AVG(amount)>1 ORDER BY mean,user_id',
            'SELECT user_id,COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY user_id DESC LIMIT 5',
            'SELECT amount,user_id,SUM(user_id) AS total FROM orders WHERE amount=1 GROUP BY amount,user_id ORDER BY user_id',
            'SELECT active,label,COUNT(*) AS n FROM business.items GROUP BY active,label ORDER BY active NULLS FIRST,label NULLS LAST',
            'SELECT a.user_id FROM orders a JOIN orders b ON a.user_id=b.user_id AND a.amount=b.amount JOIN orders c ON b.user_id=c.user_id WHERE a.user_id<10 ORDER BY a.user_id']
        for sql in operator_queries:
            oracle=db.execute(sql.replace('ROUND(value)','round_even(value,0)').replace('business.items',"read_parquet("+literal(typed)+")").replace('business.money','money').replace('business.floating','floating'))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            equal=len(actual)==len(expected) and all(len(a)==len(b) and all(equal_cell(x,y,f) for x,y,f in zip(a,b,floating)) for a,b in zip(actual,expected))
            if not equal:
                (root/'operator-mismatch.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            assert equal,(sql,actual,expected)
        union_queries=[
            'SELECT user_id AS x FROM orders WHERE user_id<3 UNION ALL SELECT user_id AS other FROM orders WHERE user_id<3 ORDER BY x',
            '(SELECT user_id AS x FROM orders ORDER BY user_id DESC LIMIT 2) UNION ALL (SELECT user_id FROM orders ORDER BY user_id LIMIT 3) ORDER BY x DESC LIMIT 4 OFFSET 1',
            '(SELECT user_id AS x FROM orders ORDER BY amount DESC NULLS LAST,user_id LIMIT 2) UNION ALL (SELECT user_id FROM orders WHERE user_id<2) ORDER BY x',
            'SELECT s.x FROM (SELECT amount AS x FROM orders WHERE user_id<4 UNION ALL SELECT amount FROM orders WHERE user_id<4) s ORDER BY s.x NULLS FIRST',
            'SELECT CAST(id AS INTEGER) AS x FROM business.money UNION ALL SELECT id FROM business.money ORDER BY x',
            'SELECT CAST(price AS DECIMAL(12,3)) AS x FROM business.money UNION ALL SELECT CAST(price AS DECIMAL(18,4)) FROM business.money ORDER BY x NULLS FIRST',
            'SELECT SUM(user_id) AS x FROM orders WHERE user_id<3 UNION ALL SELECT SUM(amount) FROM orders WHERE user_id<3 ORDER BY x',
            'SELECT AVG(amount) AS x FROM orders WHERE user_id<3 UNION ALL SELECT AVG(amount) FROM orders WHERE user_id<4 ORDER BY x',
            'SELECT user_id AS x FROM orders WHERE user_id<0 UNION ALL SELECT user_id FROM orders WHERE user_id<2 ORDER BY x',
            'SELECT CAST(NULL AS BIGINT) AS x FROM orders WHERE user_id<2 UNION ALL SELECT user_id FROM orders WHERE user_id<2 ORDER BY x NULLS FIRST',
            'SELECT label,active,day FROM business.items WHERE id<2 UNION ALL SELECT label,active,day FROM business.items WHERE id<2 ORDER BY label NULLS FIRST,active NULLS FIRST,day',

            'WITH s AS (SELECT user_id AS x FROM orders WHERE user_id<2 UNION ALL SELECT user_id FROM orders WHERE user_id<2) SELECT x,COUNT(*) AS n FROM s GROUP BY x ORDER BY x',
        ]
        for sql in union_queries:
            oracle=db.execute(sql.replace('business.money','money').replace('business.items',"read_parquet("+literal(typed)+")"))
            floating=[str(d[1])=='DOUBLE' for d in oracle.description]
            expected=[[None if v is None else ('t' if v else 'f') if isinstance(v,bool) else format(v,'f') if isinstance(v,Decimal) else str(v) for v in row] for row in oracle.fetchall()]
            actual=query(sql)
            assert len(actual)==len(expected) and all(all(equal_cell(a,b,f) for a,b,f in zip(row,want,floating)) for row,want in zip(actual,expected)),(sql,actual,expected)

        (root/'relations-acceptance.json').write_text(json.dumps({'ordered_queries':operator_queries,'union_queries':union_queries},indent=2)+'\n')

    checks = {
        'relational_semantics': relational_semantics,
        'unordered_relations': unordered_relations,
        'non_equi_joins': non_equi_joins,
        'null_join_keys': null_join_keys,
        'empty_joins': empty_joins,
        'set_null_semantics': set_null_semantics,
        'grouping_sets': grouping_sets,
        'typed_set_operations': typed_set_operations,
        'outer_join_shapes': outer_join_shapes,
        'nested_relations': nested_relations,
    }
    if case == 'set-operations':
        selected = ('typed_set_operations',)
    elif case == 'outer-joins':
        selected = ('typed_set_operations', 'outer_join_shapes')
    elif case == 'resident-relations':
        selected = (subcase,) if subcase else tuple(checks)
    else:
        selected = ('typed_set_operations', 'outer_join_shapes', 'nested_relations')
    for check in selected:
        checks[check]()
