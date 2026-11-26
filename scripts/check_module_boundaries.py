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
MODULES = {
    "catalog": Path("modules/data/metadata"),
    "catalyst": Path("modules/query/catalyst"),
    "cli": Path("modules/application"),
    "client": Path("modules/distributed/master/client"),
    "common": Path("modules/foundation/common"),
    "configuration": Path("modules/foundation/configuration"),
    "duckdb": Path("modules/engine/duckdb"),
    "execution": Path("modules/query/execution"),
    "executor": Path("modules/engine/executor"),
    "frontend": Path("modules/frontend/postgres"),
    "master": Path("modules/distributed/master"),
    "native_planning": Path("modules/query/native_planning"),
    "optimizer": Path("modules/query/optimizer"),
    "plan": Path("modules/query/plan"),
    "protocol": Path("modules/distributed/protocol"),
    "rdd": Path("modules/distributed/rdd"),
    "result": Path("modules/engine/result"),
    "runtime_filter": Path("modules/distributed/runtime_filter"),
    "scheduler": Path("modules/distributed/scheduler"),
    "spark_task": Path("modules/query/spark_task"),
    "sql": Path("modules/query/sql_configuration"),
    "storage": Path("modules/data/storage"),
    "table": Path("modules/data/table"),
    "task_backend": Path("modules/distributed/task_backend"),
    "transaction": Path("modules/data/transaction"),
    "transport": Path("modules/foundation/transport"),
    "worker": Path("modules/distributed/worker"),
}
WORKER = MODULES["worker"]
SOURCE_SUFFIXES = {".cpp", ".hpp", ".c", ".h", ".inc"}


def includes(text):
    # Quoted includes are project-local. Angle includes are checked when they
    # name our public namespace; external SDK/system headers remain external.
    for quoted, angled in INCLUDE.findall(text):
        if quoted or angled.startswith("lemo/"):
            yield quoted or angled


def include_target(source, name):
    if name.startswith("lemo/"):
        module = MODULES.get(name.split("/")[1])
        if module is not None:
            return (ROOT / module / "include" / name).resolve()
    return (source.parent / name).resolve()


def owner(path):
    relative = path.relative_to(ROOT)
    for name, module in MODULES.items():
        if relative.is_relative_to(module / "src"):
            relative = Path("src") / name / relative.relative_to(module / "src")
            break
        if relative.is_relative_to(module / "include"):
            relative = relative.relative_to(module)
            break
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
    for base in (ROOT / module / subtree for module in MODULES.values()
                 for subtree in ("src", "include")):
        for source in sorted(base.rglob("*")):
            if source.suffix not in SOURCE_SUFFIXES:
                continue
            count += 1
            source_owner = owner(source)
            if source_owner not in ALLOWED:
                errors.append(f"{source.relative_to(ROOT)}: unknown module {source_owner}")
                continue
            text = source.read_text()
            cancelled_leaf = ROOT / "modules/foundation/common/include/lemo/common/cancelled.hpp"
            if source == cancelled_leaf and any(quoted or angled != "stdexcept" for quoted, angled in INCLUDE.findall(text)):
                errors.append(f"{source.relative_to(ROOT)}: Cancelled exception identity must be standard-library-only")
            native_batch_leaf = ROOT / "modules/foundation/common/include/lemo/common/native_batch_iterator.hpp"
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
                client_api = source_owner == "master" and target == ROOT / WORKER / "include/lemo/worker/client.hpp"
                fingerprint_api = source_owner == "executor" and target == ROOT / "modules/data/storage/include/lemo/storage/immutable_file.hpp"
                # Native NonFatal classification needs only the existing exception
                # identity, never cancellation state/callbacks or a runtime library.
                cancelled_leaf = ROOT / "modules/foundation/common/include/lemo/common/cancelled.hpp"
                cancelled_identity = source_owner in {"catalyst", "execution"} and target == cancelled_leaf
                native_batch_api = source_owner in {"catalyst", "execution"} and target == native_batch_leaf
                # Metrics exchange carries an opaque engine-owned batch; RDD only stores the receipt.
                metrics_receipt = source_owner == "rdd" and name == "lemo/common/task_metrics_state.hpp"
                # Only the native metrics tap may observe the actual RDD TaskContext.
                metrics_tap = (source == ROOT / MODULES["native_planning"] / "src/fragment/metrics.cpp"
                               and name == "lemo/rdd/task_context.hpp")
                # V2 write preparation uses the existing config exception identity.
                write_exception = (source == ROOT / MODULES["execution"] / "src/datasources/v2/v2_writes.cpp"
                                   and name == "lemo/configuration/spark_exception.hpp")
                allowed = (target_owner in ALLOWED[source_owner] or client_api or fingerprint_api or cancelled_identity
                           or native_batch_api or metrics_receipt or metrics_tap or write_exception)
                if source_owner != "cli" and not allowed:
                    errors.append(f"{source.relative_to(ROOT)}: {source_owner} must not include {name}")
    # The production frontend's public plan closure cannot pull Stage/Task or
    # physical storage APIs back in through an indirect include.
    pending = [ROOT / "modules/query/plan/include/lemo/plan/native_query.hpp",
               ROOT / "modules/query/plan/include/lemo/plan/source_binding.hpp",
               *[p for base in (ROOT / MODULES["frontend"] / "src", ROOT / MODULES["frontend"] / "include")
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
    for source in (ROOT / "modules/frontend/postgres/src/pg").glob("*.c"):
        if "LEMO_CLUSTER" in source.read_text():
            errors.append(f"{source.relative_to(ROOT)}: PG integration must use the typed gateway")
    # The materialized Shuffle core and row routing must not acquire an engine
    # dependency through either a direct or a transitive public include.
    pending = [ROOT / WORKER / "include/lemo/worker/shuffle_io.hpp", ROOT / WORKER / "src/shuffle_io.cpp",
               ROOT / "modules/foundation/common/include/lemo/common/partition_rows.hpp", ROOT / "modules/foundation/common/src/partition_rows.cpp"]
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
    pending = [ROOT / "modules/foundation/common/include/lemo/common/statistics.hpp", ROOT / "modules/foundation/common/src/statistics.cpp"]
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
    for name in ("modules/distributed/master/src/planning/physical_stages.cpp", "modules/distributed/master/src/planning/output.cpp", str(WORKER / "src/fragment_execution.cpp")):
        source = ROOT / name
        text = source.read_text()
        if re.search(r"(?:\.|->)legacy\b|\blocal_sql\b", text):
            errors.append(f"{name}: normal computation reaches SQL compatibility fields")
        operations = set(re.findall(r"TaskOperation::(\w+)", text))
        if operations - {"LocalPlan"}:
            errors.append(f"{name}: normal computation depends on dedicated task operations")
    # The resident PG frontend prepares only native Query envelopes. Historical
    # public wire readers remain available to explicit local artifact execution.
    pg_adapter = ROOT / "modules/frontend/postgres/src/pg/plan_adapter.c"
    pg_text = pg_adapter.read_text()
    retired = re.findall(r"\b(?:lemo_pg_convert_query|convert_scope|normalize_numeric|GraphBuild|graph_plan|lemo_pg_adapt_graph)\b", pg_text)
    if retired or re.search(r"LEMO_NATIVE_QUERY_[23]\b", pg_text):
        errors.append("modules/frontend/postgres/src/pg/plan_adapter.c: retired PG business-plan generator/cache shell returned")
    # The CLI composes the compiler; it must not inspect or reconstruct native
    # programs. Eligibility and port/envelope adaptation belong to the bridge.
    entry = ROOT / "modules/application/src/sql_execution.cpp"
    if re.search(r"\b(?:decode_native_region|make_native_region|NativeTaskRegion)\b", entry.read_text()):
        errors.append("modules/application/src/sql_execution.cpp: native program inspection belongs to native_planning")
    # Each implementation has one build owner; moving a file must not silently
    # leave it unbuilt or compile it into two role libraries.
    references = []
    cmake_files = [ROOT / "CMakeLists.txt", *sorted((ROOT / "cmake").glob("*.cmake")),
                   *sorted((ROOT / "modules").rglob("*.cmake")),
                   *sorted((ROOT / "services").rglob("CMakeLists.txt"))]
    for cmake_file in cmake_files:
        for name in re.findall(r"(?:\.\./)*(?:modules/[\w/.-]+/)?src/[\w/.-]+\.(?:cpp|c)\b", cmake_file.read_text()):
            # Module declarations are included in the root directory scope;
            # the independent service CMake projects retain their own scope.
            base = ROOT if (cmake_file.parent == ROOT / "cmake" or
                            ROOT / "modules" in cmake_file.parents) else cmake_file.parent
            references.append(str((base / name).resolve().relative_to(ROOT)))
    sources = {str(path.relative_to(ROOT)) for base in (ROOT / module / "src" for module in MODULES.values())
               for path in base.rglob("*") if path.suffix in {".cpp", ".c"}}
    for source in sorted(sources | set(references)):
        occurrences = references.count(source)
        isolated_foundations = {
            "modules/foundation/common/src/query_trace.cpp", "modules/foundation/common/src/schema.cpp", "modules/foundation/common/src/async_log.cpp", "modules/data/metadata/src/metadata_client.cpp",
            "modules/data/metadata/src/metadata_rpc_client.cpp", "modules/data/metadata/src/metadata_wire.cpp", "modules/foundation/transport/src/value_wire.cpp",
            "modules/data/storage/src/fingerprint.cpp", "modules/data/storage/src/immutable_file.cpp", "modules/data/storage/src/hdfs.cpp",
            "modules/data/storage/src/hdfs_native_backend.cpp", "modules/data/storage/src/hdfs_writer.cpp",
            "modules/foundation/transport/src/endpoint.cpp", "modules/foundation/transport/src/client.cpp", "modules/foundation/transport/src/server.cpp", "modules/foundation/transport/src/rpc_pool.cpp", "modules/foundation/transport/src/rpc_trace.cpp",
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
