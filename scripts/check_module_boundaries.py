#!/usr/bin/env python3
"""Check source ownership without allowing shared code to depend on service roles."""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ALLOWED = {
    "planning_owner": {"planning_owner"},
    "planning_heap": {"planning_heap", "planning_owner"},
    "configuration": {"configuration"},
    "sql": {"sql", "configuration", "rdd"},
    "catalyst": {"catalyst", "sql", "planning_heap"},
    "spark_task": {"protocol", "planning_heap", "spark_task", "execution", "catalyst", "duckdb", "native_planning", "common", "task_backend", "executor", "rdd"},
    "common": {"common"},
    "duckdb": {"duckdb", "common"},
    "client": {"client", "common", "plan", "protocol", "transport"},
    "transport": {"transport", "common"},
    "protocol": {"protocol", "common", "transport", "storage"},
    "plan": {"plan", "common", "protocol", "storage", "duckdb"},
    "result": {"result", "common", "protocol", "executor", "transport"},
    "executor": {"executor", "common", "duckdb"},
    "task_backend": {"task_backend", "rdd", "executor"},
    "scheduler": {"scheduler", "rdd"},
    "execution": {"execution", "catalyst", "rdd", "sql", "planning_owner", "planning_heap"},
    "rdd": {"rdd", "configuration"},
    "execution": {"execution", "catalyst", "rdd", "sql", "planning_owner", "planning_heap"},
    "rdd": {"rdd", "configuration"},
    "optimizer": {"optimizer", "plan", "common"},
    "runtime_filter": {"runtime_filter", "master", "plan", "protocol", "common"},
    "native_planning": {"planning_heap", "native_planning", "common", "protocol", "plan", "duckdb", "catalyst", "sql", "configuration"},
    "storage": {"storage", "common", "executor"},
    "frontend": {"frontend", "client", "plan", "common", "protocol", "transport"},
    "master": {"result", "master", "plan", "common", "protocol", "storage", "transport", "executor", "scheduler"},
    "worker": {"result", "worker", "client", "common", "protocol", "storage", "transport", "executor", "native_planning", "duckdb", "rdd"},
    "catalog": {"catalog", "common", "storage", "transport"},
    "table": {"table", "catalog", "common", "storage", "executor", "plan", "protocol", "transport"},
    "transaction": {"transaction", "table", "catalog", "common", "storage", "executor", "plan", "protocol", "transport"},
    "cli": set(),  # The entry layer composes roles explicitly.
}
INCLUDE = re.compile(r'^\s*#\s*include\s*(?:"([^"]+)"|<([^>]+)>)', re.MULTILINE)
SOURCE_SUFFIXES = {".cpp", ".hpp", ".c", ".h", ".inc"}


def includes(text):
    # Quoted includes are project-local. Angle includes are checked when they
    # name our public namespace; external SDK/system headers remain external.
    for quoted, angled in INCLUDE.findall(text):
        if quoted or angled.startswith("lemo/"):
            yield quoted or angled


def include_target(source, name):
    return ((ROOT / "include" / name) if name.startswith("lemo/") else source.parent / name).resolve()


def owner(path):
    relative = path.relative_to(ROOT)
    # These std/collector foundations keep their public include locations while
    # remaining independent of the Catalyst-dependent execution module.
    for module, basename in (("planning_owner", "planning_owner_executor"),
                             ("planning_heap", "planning_heap"),
                             ("planning_heap", "planning_member_view")):
        if relative.as_posix() in ("include/lemo/execution/" + basename + ".hpp",
                                   "src/execution/" + basename + ".cpp"):
            return module
    if relative.parts[0] == "include":
        return relative.parts[2]
    return relative.parts[1]


def main():
    errors = []
    count = 0
    for base in (ROOT / "src", ROOT / "include" / "lemo"):
        for source in sorted(base.rglob("*")):
            if source.suffix not in SOURCE_SUFFIXES:
                continue
            count += 1
            source_owner = owner(source)
            if source_owner not in ALLOWED:
                errors.append(f"{source.relative_to(ROOT)}: unknown module {source_owner}")
                continue
            text = source.read_text()
            cancelled_leaf = ROOT / "include/lemo/common/cancelled.hpp"
            if source == cancelled_leaf and any(quoted or angled != "stdexcept" for quoted, angled in INCLUDE.findall(text)):
                errors.append(f"{source.relative_to(ROOT)}: Cancelled exception identity must be standard-library-only")
            native_batch_leaf = ROOT / "include/lemo/common/native_batch_iterator.hpp"
            if source == native_batch_leaf and any(quoted or angled != "memory" for quoted, angled in INCLUDE.findall(text)):
                errors.append(f"{source.relative_to(ROOT)}: native batch cursor must remain an opaque standard-library-only interface")
            for name in includes(text):
                target = include_target(source, name)
                if not target.is_file():
                    errors.append(f"{source.relative_to(ROOT)}: missing include {name}")
                    continue
                try:
                    target_owner = owner(target)
                except ValueError:
                    errors.append(f"{source.relative_to(ROOT)}: include escapes source tree: {name}")
                    continue
                # The master uses the remote Worker client, never the Worker implementation.
                client_api = source_owner == "master" and target == ROOT / "include/lemo/worker/client.hpp"
                fingerprint_api = source_owner == "executor" and target == ROOT / "include/lemo/storage/immutable_file.hpp"
                # Native NonFatal classification needs only the existing exception
                # identity, never cancellation state/callbacks or a runtime library.
                cancelled_leaf = ROOT / "include/lemo/common/cancelled.hpp"
                cancelled_identity = source_owner in {"catalyst", "execution"} and target == cancelled_leaf
                native_batch_api = source_owner in {"catalyst", "execution"} and target == native_batch_leaf
                if source_owner != "cli" and target_owner not in ALLOWED[source_owner] and not client_api and not fingerprint_api and not cancelled_identity and not native_batch_api:
                    errors.append(f"{source.relative_to(ROOT)}: {source_owner} must not include {name}")
    # The production frontend's public plan closure cannot pull Stage/Task or
    # physical storage APIs back in through an indirect include.
    pending = [ROOT / "include/lemo/plan/native_query.hpp",
               ROOT / "include/lemo/plan/source_binding.hpp",
               *[p for base in (ROOT / "src/frontend", ROOT / "include/lemo/frontend")
                 for p in base.rglob("*") if p.suffix in SOURCE_SUFFIXES]]
    seen = set()
    forbidden = {"lemo/plan/plan.hpp", "lemo/plan/rdd.hpp", "lemo/protocol/task.hpp",
                 "lemo/protocol/remote_task.hpp"}
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = source.read_text()
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/duckdb/)', text):
            errors.append(f"frontend query contract reaches DuckDB types: {source.relative_to(ROOT)}")
        for name in includes(text):
            if name in forbidden:
                errors.append(f"frontend query contract reaches execution-only header: {name}")
            target = include_target(source, name)
            if target.is_relative_to(ROOT) and target.is_file():
                pending.append(target)
    for source in (ROOT / "src/frontend/pg").glob("*.c"):
        if "LEMO_CLUSTER" in source.read_text():
            errors.append(f"{source.relative_to(ROOT)}: PG integration must use the typed gateway")
    # The materialized Shuffle core and row routing must not acquire an engine
    # dependency through either a direct or a transitive public include.
    pending = [ROOT / "include/lemo/worker/shuffle_io.hpp", ROOT / "src/worker/shuffle_io.cpp",
               ROOT / "include/lemo/common/partition_rows.hpp", ROOT / "src/common/partition_rows.cpp"]
    seen = set()
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = source.read_text()
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/executor)', text):
            errors.append(f"Shuffle core reaches engine dependency: {source.relative_to(ROOT)}")
        for name in includes(text):
            target = include_target(source, name)
            if target.is_relative_to(ROOT) and target.is_file():
                pending.append(target)
    # Statistical facts must remain usable without formats, plans or an engine,
    # including indirect includes through other common headers.
    pending = [ROOT / "include/lemo/common/statistics.hpp", ROOT / "src/common/statistics.cpp"]
    seen = set()
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = source.read_text()
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/(?:plan|table|storage|executor|optimizer))', text):
            errors.append(f"Statistics facts reach a format/plan/engine dependency: {source.relative_to(ROOT)}")
        for name in includes(text):
            target = include_target(source, name)
            if target.is_relative_to(ROOT) and target.is_file():
                pending.append(target)
    # The normal Stage compiler and fragment executor must stay independent of
    # operation-specific compatibility payloads. Dispatch/codec adapters own them.
    for name in ("src/master/planning/physical_stages.cpp", "src/master/planning/output.cpp", "src/worker/fragment_execution.cpp"):
        source = ROOT / name
        text = source.read_text()
        if re.search(r"(?:\.|->)legacy\b|\blocal_sql\b", text):
            errors.append(f"{name}: normal computation reaches SQL compatibility fields")
        operations = set(re.findall(r"TaskOperation::(\w+)", text))
        if operations - {"LocalPlan"}:
            errors.append(f"{name}: normal computation depends on dedicated task operations")
    # The resident PG frontend prepares only native Query envelopes. Historical
    # public wire readers remain available to explicit local artifact execution.
    pg_adapter = ROOT / "src/frontend/pg/plan_adapter.c"
    pg_text = pg_adapter.read_text()
    retired = re.findall(r"\b(?:lemo_pg_convert_query|convert_scope|normalize_numeric|GraphBuild|graph_plan|lemo_pg_adapt_graph)\b", pg_text)
    if retired or re.search(r"LEMO_NATIVE_QUERY_[23]\b", pg_text):
        errors.append("src/frontend/pg/plan_adapter.c: retired PG business-plan generator/cache shell returned")
    # The CLI composes the compiler; it must not inspect or reconstruct native
    # programs. Eligibility and port/envelope adaptation belong to the bridge.
    entry = ROOT / "src/cli/sql_execution.cpp"
    if re.search(r"\b(?:decode_native_region|make_native_region|NativeTaskRegion)\b", entry.read_text()):
        errors.append("src/cli/sql_execution.cpp: native program inspection belongs to native_planning")
    # Each implementation has one build owner; moving a file must not silently
    # leave it unbuilt or compile it into two role libraries.
    references = []
    cmake_files = [ROOT / "CMakeLists.txt", *sorted((ROOT / "cmake").glob("*.cmake")),
                   *sorted((ROOT / "services").rglob("CMakeLists.txt"))]
    for cmake_file in cmake_files:
        for name in re.findall(r"(?:\.\./)*src/[\w/.-]+\.(?:cpp|c)\b", cmake_file.read_text()):
            base = ROOT if cmake_file.parent == ROOT / "cmake" else cmake_file.parent
            references.append(str((base / name).resolve().relative_to(ROOT)))
    sources = {str(path.relative_to(ROOT)) for path in (ROOT / "src").rglob("*") if path.suffix in {".cpp", ".c"}}
    for source in sorted(sources | set(references)):
        occurrences = references.count(source)
        isolated_foundations = {
            "src/common/query_trace.cpp", "src/common/schema.cpp", "src/common/async_log.cpp", "src/catalog/metadata_client.cpp",
            "src/catalog/metadata_rpc_client.cpp", "src/catalog/metadata_wire.cpp", "src/transport/value_wire.cpp",
            "src/storage/fingerprint.cpp", "src/storage/immutable_file.cpp", "src/storage/hdfs.cpp",
            "src/storage/hdfs_native_backend.cpp", "src/storage/hdfs_writer.cpp",
            "src/transport/endpoint.cpp", "src/transport/client.cpp", "src/transport/server.cpp", "src/transport/rpc_pool.cpp", "src/transport/rpc_trace.cpp",
        }
        expected = 2 if source in isolated_foundations else 1
        if source not in sources or occurrences != expected:
            errors.append(f"{source}: expected {expected} CMake toolchain owner(s), found {occurrences}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"PASS module ownership and include boundaries ({count} source/header files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
