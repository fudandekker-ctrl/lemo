#!/usr/bin/env python3
"""Inventory SQLQueryTestSuite inputs and golden files for Spark 4.0.1."""

import argparse
import hashlib
from itertools import product
import json
from pathlib import Path
import re
import sys

SPARK_COMMIT = "29434ea766b0fc3c3bf6eaadb43a8f931133649e"
SQL_TESTS = Path("sql/core/src/test/resources/sql-tests")
QUERY_MARKER = re.compile(r"^-- !query\s*$", re.MULTILINE)
GOLDEN_SECTION = re.compile(r"^-- !query (schema|output|analysis)[ \t]*$", re.MULTILINE)
PLAN_CHILD = re.compile(r"^((?: {3}|:  )*)(?:\+-|:-) (\w.*)$")
# SQLQueryTestSuite.sparkConf at SPARK_COMMIT, before per-file settings.
SPARK_SUITE_SETTINGS = [
    ["spark.sql.shuffle.partitions", "4"],
    ["spark.sql.datetime.java8API.enabled", "true"],
    ["spark.test.noSerdeInExplain", "true"],
]


def split_input(text):
    code, comments = [], []
    for line in text.splitlines():
        stripped = line.strip()
        target = comments if stripped.startswith("--") and not stripped.startswith(
            "--QUERY-DELIMITER") else code
        target.append(line)
    return code, comments


def split_queries(lines):
    queries, pending = [], []
    delimited = None
    for line in lines:
        marker = line.strip()
        if marker.startswith("--QUERY-DELIMITER-START"):
            if delimited is not None:
                raise ValueError("nested query delimiter")
            queries.extend(re.split(r"(?<=[^\\]);", "\n".join(pending)))
            pending.clear()
            delimited = []
        elif marker.startswith("--QUERY-DELIMITER-END"):
            if delimited is None:
                raise ValueError("closing delimiter without opening delimiter")
            queries.append("\n".join(delimited).removesuffix(";"))
            delimited = None
        elif delimited is None:
            pending.append(line)
        else:
            delimited.append(line)
    if delimited is not None:
        raise ValueError("unclosed query delimiter")
    queries.extend(re.split(r"(?<=[^\\]);", "\n".join(pending)))
    return [statement for query in queries
            if (statement := "\n".join(line for line in query.strip().splitlines()
                                       if not line.startswith("--")).strip())]


def settings(text):
    entries = []
    for entry in text.split(","):
        key, separator, value = entry.partition("=")
        if not separator or not key.strip():
            raise ValueError(f"invalid Spark configuration: {entry!r}")
        entries.append([key.strip(), value.strip()])
    return entries


def configurations(comments):
    common = []
    dimensions = {}
    for line in comments:
        if line.startswith("--SET "):
            common.extend(settings(line[len("--SET "):]))
        elif line.startswith("--CONFIG_DIM"):
            dimension, _, config = line[len("--CONFIG_DIM"):].partition(" ")
            dimensions.setdefault(dimension, []).append(settings(config))
    return [common + [setting for alternative in combination for setting in alternative]
            for combination in product(*dimensions.values())]


def golden_evidence(root, directory, name, queries):
    entries = []
    allowed_sections = (("schema", "output"), ("output",)) if directory == "results" else (
        ("analysis",),)
    for suffix in (".out", ".out.java21"):
        path = root / directory / (name + suffix)
        if path.is_file():
            records = QUERY_MARKER.split(path.read_text(encoding="utf-8"))[1:]
            golden_queries, expectations = [], []
            for number, record in enumerate(records, start=1):
                statement, *sections = GOLDEN_SECTION.split(record)
                section_names = tuple(sections[::2])
                if section_names not in allowed_sections:
                    raise ValueError(f"{path}: invalid sections for statement {number}: {section_names}")
                golden_queries.append(statement.strip())
                expectation = {}
                for index, (section, value) in enumerate(zip(section_names, sections[1::2])):
                    # Spark frames each section with a header newline. The
                    # final section is followed by the record separator or EOF
                    # newline. Extra newlines can be empty result rows.
                    separator = "\n\n\n" if index == len(section_names) - 1 and number < len(records) else "\n"
                    if not value.startswith("\n") or not value.endswith(separator):
                        raise ValueError(f"{path}: invalid {section} framing for statement {number}")
                    expectation[section] = value[1:-len(separator)]
                expectations.append(expectation)
            sequence_matches = golden_queries == queries
            entries.append({
                "path": path.relative_to(root).as_posix(),
                "statement_count": len(records),
                "input_sequence_matches": sequence_matches,
                "expectations": expectations if sequence_matches else None,
            })
    return entries


def golden_result_order(analysis):
    """Read SQLQueryTestHelper.isSemanticallySorted from an analyzer golden tree."""
    if not analysis or analysis.startswith(("[", "org.apache.spark.", "java.")):
        return None
    root, *lines = analysis.splitlines()
    reachable = []
    stops = {"Join", "Aggregate", "Generate", "Sample", "Distinct"}
    descriptions = {"DescribeTableCommand", "DescribeColumnCommand", "DescribeRelation", "DescribeColumn"}

    def visit(node, depth):
        del reachable[depth:]
        if depth > len(reachable):
            # Expression subqueries are rendered as extra descendants, not plan children.
            return False
        kind = node.split(maxsplit=1)[0]
        visible = (depth == 0 or reachable[-1]) and kind not in stops
        reachable.append(visible)
        return visible and (kind in descriptions or
                            (kind == "Sort" and node.endswith("], true")))

    if visit(root, 0):
        return "ordered"
    for line in lines:
        child = PLAN_CHILD.match(line)
        if child and visit(child[2], len(child[1]) // 3 + 1):
            return "ordered"
    return "row_bag"


def suite_context(name, comments):
    # Keep the Java golden variant in golden_evidence. Test registration and
    # session setup follow SQLQueryTestSuite.listTestCases and runQueries.
    settings = [["spark.sql.ansi.enabled", "true"]]
    fixtures = ["spark_sql_query_test_tables"]
    variants = ["sql"]
    if name.startswith("udf/"):
        variants = ["scala_udf", "python_udf", "scalar_pandas_udf"]
    elif name.startswith("udaf/"):
        variants = ["grouped_agg_pandas_udf"]
    elif name.startswith("udtf/"):
        variants = ["python_udtfs"]
    if name.startswith(("postgreSQL/", "udf/postgreSQL/")):
        settings.append(["spark.sql.legacy.interval.enabled", "true"])
        fixtures.append("postgresql_suite_udfs")
    elif name.startswith("nonansi/"):
        settings = [["spark.sql.ansi.enabled", "false"]]
    elif name.startswith("timestampNTZ/"):
        settings = [["spark.sql.timestampType", "TIMESTAMP_NTZ"]]
    if name == "pipe-operators.sql":
        fixtures.append("tpcds_table_schemas")
    return {
        "execution_variants": variants,
        "analyzer_variant_registered": not name.startswith("udaf/"),
        "session_settings_before_directives": settings,
        "fixtures": fixtures,
        "cte_execution_cross_check": name == "cte.sql",
        "ignored_by_spark_suite": "ignored.sql" in name.lower(),
        "requires_bash": "transform.sql" in name.lower(),
        # PostgreSQL comparison tooling consumes ONLY_IF. Capture the raw
        # directive without interpreting it as a Spark runner skip.
        "only_if_directives": [line.removeprefix("--ONLY_IF ").strip() for line in comments
                               if line.startswith("--ONLY_IF ")],
    }


def inventory(root):
    inputs = root / "inputs"
    sources = {path.relative_to(inputs).as_posix(): split_input(path.read_text(encoding="utf-8"))
               for path in sorted(inputs.rglob("*.sql"))}
    if not sources:
        raise ValueError(f"no SQLQueryTestSuite inputs under {inputs}")
    suites = []
    for name, (code, comments) in sources.items():
        imports = [line[len("--IMPORT "):] for line in comments if line.startswith("--IMPORT ")]
        imported_code = [line for dependency in imports if dependency in sources
                         for line in sources[dependency][0]]
        queries = split_queries(imported_code + code)
        context = suite_context(name, comments)
        directive_sets = configurations(comments)
        initial_settings = SPARK_SUITE_SETTINGS + context["session_settings_before_directives"]
        suites.append({
            "input": name,
            "imports": imports,
            "unresolved_imports": [dependency for dependency in imports if dependency not in sources],
            "spark_suite_context": context,
            "directive_configuration_sets": directive_sets,
            "effective_initial_configuration_sets": [
                dict(initial_settings + directives) for directives in directive_sets
            ],
            "statements": queries,
            "execution_golden_files": golden_evidence(root, "results", name, queries),
            "analyzer_golden_files": golden_evidence(root, "analyzer-results", name, queries),
        })
    return {
        "spark_baseline_commit": SPARK_COMMIT,
        "execution_status": "not_run",
        "spark_suite_settings": SPARK_SUITE_SETTINGS,
        "inputs": suites,
    }


def verify_file_index(root, index):
    if index["spark_commit"] != SPARK_COMMIT or index["resource_root"] != SQL_TESTS.as_posix():
        raise ValueError("file index uses a different Spark baseline or resource root")
    reference = {"inputs": {}, "results": {}, "analyzer-results": {}}
    for record in index["inputs"]:
        reference["inputs"][record["input"]] = record["blob_sha"]
        for directory in ("results", "analyzer-results"):
            reference[directory].update(record[directory])
    for directory, files in reference.items():
        source = root / directory
        actual = {}
        for path in source.rglob("*"):
            if not path.is_file():
                continue
            suffixes = (".sql",) if directory == "inputs" else (".sql.out", ".sql.out.java21")
            if path.name.endswith(suffixes):
                data = path.read_bytes()
                blob = f"blob {len(data)}\0".encode() + data
                actual[path.relative_to(source).as_posix()] = hashlib.sha1(blob).hexdigest()
        missing = sorted(files.keys() - actual.keys())
        unexpected = sorted(actual.keys() - files.keys())
        changed = sorted(name for name in files.keys() & actual.keys() if files[name] != actual[name])
        if missing or unexpected or changed:
            raise ValueError(f"{directory}: missing={missing}, unexpected={unexpected}, changed={changed}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spark_source", type=Path, help=f"source tree from {SPARK_COMMIT}")
    parser.add_argument("--file-index", type=Path, help="pinned Git tree index for corpus verification")
    args = parser.parse_args()
    root = args.spark_source / SQL_TESTS
    if args.file_index:
        verify_file_index(root, json.loads(args.file_index.read_text(encoding="utf-8")))
    manifest = inventory(root)
    if args.file_index:
        for suite in manifest["inputs"]:
            if suite["unresolved_imports"]:
                raise ValueError(f'{suite["input"]}: unresolved imports {suite["unresolved_imports"]}')
            for golden in suite["execution_golden_files"] + suite["analyzer_golden_files"]:
                if not golden["input_sequence_matches"]:
                    raise ValueError(f'{golden["path"]}: statements do not match the input sequence')
    manifest["file_index_verified"] = bool(args.file_index)
    json.dump(manifest, sys.stdout, ensure_ascii=False, indent=2)
    print()


if __name__ == "__main__":
    main()
