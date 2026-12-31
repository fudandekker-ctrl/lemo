#!/usr/bin/env python3
"""Check source ownership without allowing shared code to depend on service roles."""
from collections import Counter
from functools import lru_cache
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
    "cluster": {"cluster", "protocol", "common", "transport"},
    "common": {"common"},
    "duckdb": {"duckdb", "common"},
    "client": {"client", "common", "plan", "protocol", "transport"},
    "transport": {"transport", "common"},
    "query_protocol": {"query_protocol", "common", "transport"},
    "protocol": {"protocol", "common", "transport", "storage"},
    "protocol_wire": {"protocol_wire", "protocol", "common", "transport"},
    "metadata_model": {"metadata_model", "common"},
    "adaptive_contracts": {"adaptive_contracts", "plan", "common"},
    "adaptive_statistics": {"adaptive_statistics", "adaptive_contracts", "plan", "common"},
    "adaptive_native": {"adaptive_native", "adaptive_statistics", "adaptive_contracts", "compilation", "plan", "common"},
    "query_handoff": {"query_handoff", "plan", "common", "protocol", "cluster"},
    "compilation": {"compilation", "plan", "common"},
    "physical_compilation": {"physical_compilation", "compilation", "plan", "common"},
    "plan": {"plan", "common", "protocol", "storage", "duckdb"},
    "result": {"result", "common", "protocol", "executor", "transport"},
    "executor": {"executor", "common", "duckdb"},
    "task_backend": {"task_backend", "rdd", "executor"},
    "scheduler": {"scheduler", "rdd"},
    "execution": {"execution", "catalyst", "rdd", "sql", "planning_owner", "planning_heap"},
    "rdd": {"rdd", "configuration"},
    "optimizer": {"optimizer", "plan", "common"},
    "runtime_filter": {"query_handoff", "runtime_filter", "plan", "protocol", "common"},
    "native_planning": {"planning_heap", "native_planning", "common", "protocol", "plan", "duckdb", "catalyst", "sql", "configuration"},
    "native_fragment": {"native_fragment", "common", "protocol", "plan", "duckdb", "metadata_model"},
    "storage_formats": {"storage_formats", "storage", "common", "executor"},
    "storage": {"storage", "common", "executor"},
    "duckdb_frontend": {"duckdb_frontend", "client", "plan", "common", "query_protocol", "transport", "duckdb"},
    "spark_sql_frontend": {"spark_sql_frontend", "client", "plan", "common", "query_protocol", "protocol", "transport"},
    "frontend": {"frontend", "client", "plan", "common", "protocol", "transport"},
    "master": {"query_handoff", "adaptive_contracts", "adaptive_statistics", "adaptive_native", "compilation", "cluster", "result", "master", "plan", "common", "protocol", "storage", "transport", "executor", "scheduler"},
    "worker": {"result", "worker", "client", "common", "protocol", "storage", "transport", "executor", "native_planning", "duckdb", "rdd"},
    "catalog": {"catalog", "common", "storage", "transport"},
    "table": {"table", "catalog", "common", "storage", "executor", "plan", "protocol", "transport"},
    "transaction": {"transaction", "catalog", "common", "storage", "executor", "protocol", "transport"},
    "cli": set(),  # Query integration composes planning/runtime adapters.
    "metadata_service": {"metadata_service", "catalog", "transaction", "transport", "common"},
    "application": set(),  # Product entry composes role services.
}
# Query wire was split from Task wire; existing protocol consumers retain the
# narrower query-contract dependency, while query contracts cannot import Tasks.
for dependencies in ALLOWED.values():
    if "protocol" in dependencies:
        dependencies.add("query_protocol")
    if "native_planning" in dependencies:
        dependencies.add("native_fragment")
    if "catalog" in dependencies:
        dependencies.add("metadata_model")
ALLOWED["worker"].add("metadata_model")
for module in ("client", "master", "worker", "storage"):
    ALLOWED[module].add("protocol_wire")
INCLUDE = re.compile(r'^\s*#\s*include\s*(?:"([^"]+)"|<([^>]+)>)', re.MULTILINE)
MODULES = {
    "adaptive_contracts": Path("modules/query/adaptive/contracts"),
    "adaptive_statistics": Path("modules/query/adaptive/statistics"),
    "adaptive_native": Path("modules/query/adaptive/native"),
    "query_handoff": Path("modules/query/api/execution"),
    "compilation": Path("modules/query/compilation"),
    "physical_compilation": Path("modules/query/lowering/physical"),
    "planning_owner": Path("modules/foundation/planning_memory/owner"),
    "planning_heap": Path("modules/foundation/planning_memory/heap"),
    "query_protocol": Path("modules/query/api/protocol"),
    "protocol_wire": Path("modules/cluster/protocol_wire"),
    "metadata_model": Path("modules/catalog/model"),
    "cluster": Path("modules/cluster/membership"),
    "catalog": Path("modules/catalog/metastore"),
    "metadata_service": Path("modules/catalog/service"),
    "catalyst": Path("modules/query/catalyst"),
    "cli": Path("modules/query/integration"),
    "application": Path("modules/application"),
    "client": Path("modules/cluster/client"),
    "common": Path("modules/foundation/common"),
    "configuration": Path("modules/foundation/configuration"),
    "duckdb": Path("modules/engine/duckdb"),
    "execution": Path("modules/query/execution"),
    "executor": Path("modules/engine/executor"),
    "duckdb_frontend": Path("modules/frontend/duckdb"),
    "spark_sql_frontend": Path("modules/frontend/spark_sql"),
    "frontend": Path("modules/frontend/postgres"),
    "master": Path("modules/query/runtime/master"),
    "native_planning": Path("modules/query/native_planning"),
    "native_fragment": Path("modules/query/native_fragment"),
    "optimizer": Path("modules/query/optimizer"),
    "plan": Path("modules/query/plan"),
    "protocol": Path("modules/cluster/protocol"),
    "rdd": Path("modules/query/rdd"),
    "result": Path("modules/query/result"),
    "runtime_filter": Path("modules/query/runtime_filter"),
    "scheduler": Path("modules/query/scheduler"),
    "spark_task": Path("modules/query/spark_task"),
    "sql": Path("modules/query/sql_configuration"),
    "storage": Path("modules/storage/files"),
    "storage_formats": Path("modules/storage/formats"),
    "table": Path("modules/query/table_access"),
    "task_backend": Path("modules/query/task_backend"),
    "transaction": Path("modules/catalog/transaction"),
    "transport": Path("modules/foundation/transport"),
    "worker": Path("modules/cluster/worker"),
}
WORKER = MODULES["worker"]
SOURCE_SUFFIXES = {".cpp", ".hpp", ".c", ".h", ".inc"}


def includes(text):
    # Quoted includes are project-local. Angle includes are checked when they
    # name our public namespace; external SDK/system headers remain external.
    for quoted, angled in INCLUDE.findall(text):
        if quoted or angled.startswith("lemo/"):
            yield quoted or angled


# A public include spelling is independent of its physical module/namespace.
PUBLIC_HEADERS = {}


def index_public_headers():
    headers = {}
    conflicts = set()
    for module in MODULES.values():
        base = ROOT / module / "include"
        for header in base.rglob("*"):
            if not header.is_file():
                continue
            spelling = header.relative_to(base).as_posix()
            resolved = header.resolve()
            previous = headers.setdefault(spelling, resolved)
            if previous != resolved:
                conflicts.add(spelling)
    return headers, conflicts


def include_target(source, name):
    if name.startswith("lemo/") and name in PUBLIC_HEADERS:
        return PUBLIC_HEADERS[name]
    return (source.parent / name).resolve()


def owner(path):
    relative = path.relative_to(ROOT)
    # Reject unrelated modules by whole path components before constructing
    # candidate src/include paths. Preserve declaration order for nested roots.
    parts = relative.parts
    for name, module in MODULES.items():
        if parts[:len(module.parts)] != module.parts:
            continue
        if relative.is_relative_to(module / "src"):
            relative = Path("src") / name / relative.relative_to(module / "src")
            break
        if relative.is_relative_to(module / "include"):
            if name in {"duckdb_frontend", "spark_sql_frontend", "query_protocol", "native_fragment", "protocol_wire", "metadata_model", "adaptive_contracts", "adaptive_statistics", "adaptive_native", "query_handoff"}:
                return name
            relative = relative.relative_to(module)
            break
    # These std/collector foundations keep their public include locations while
    # remaining independent of the Catalyst-dependent execution module.
    for module, basename in (("planning_owner", "planning_owner_executor"),
                             ("planning_heap", "planning_heap"),
                             ("planning_heap", "planning_heap_trace"),
                             ("planning_heap", "planning_member_view")):
        if relative.as_posix() in ("include/lemo/execution/" + basename + ".hpp",
                                   "src/execution/" + basename + ".cpp"):
            return module
    if relative.parts[0] == "include":
        return relative.parts[2]
    return relative.parts[1]


def main():
    global PUBLIC_HEADERS
    # Share immutable observations only within this invocation. Contract fixtures
    # modify files and switch ROOT between calls; none of these caches survives.
    read_text = lru_cache(maxsize=None)(Path.read_text)
    parse_includes = lru_cache(maxsize=None)(lambda text: tuple(includes(text)))
    resolve_include = lru_cache(maxsize=None)(include_target)
    source_owner_for = lru_cache(maxsize=None)(owner)
    is_file = lru_cache(maxsize=None)(Path.is_file)

    @lru_cache(maxsize=None)
    def local_file(path):
        return path.is_relative_to(ROOT) and is_file(path)

    # Resolve against the current root on every invocation, including isolated
    # contract fixtures; never retain paths into a different checkout.
    PUBLIC_HEADERS, conflicts = index_public_headers()
    errors = [f"duplicate public include spelling: {name}" for name in sorted(conflicts)]
    cancelled_leaf = ROOT / "modules/foundation/common/include/lemo/common/cancelled.hpp"
    native_batch_leaf = ROOT / "modules/foundation/common/include/lemo/common/native_batch_iterator.hpp"
    diagnostic_leaf = ROOT / "modules/foundation/common/include/lemo/common/compilation_diagnostic_scope.hpp"
    metrics_source = ROOT / MODULES["native_fragment"] / "src/metrics.cpp"
    write_source = ROOT / MODULES["execution"] / "src/datasources/v2/write_preparation.cpp"
    catalog_adapter = ROOT / MODULES["catalog"] / "src/iceberg_references.cpp"
    wire_header = ROOT / MODULES["plan"] / "include/lemo/plan/query_wire.hpp"
    count = 0
    for base in (ROOT / module / subtree for module in MODULES.values()
                 for subtree in ("src", "include")):
        for source in sorted(base.rglob("*")):
            if source.suffix not in SOURCE_SUFFIXES:
                continue
            count += 1
            source_owner = source_owner_for(source)
            if source_owner not in ALLOWED:
                errors.append(f"{source.relative_to(ROOT)}: unknown module {source_owner}")
                continue
            source_parts = source.relative_to(ROOT).parts
            text = read_text(source)
            if source_owner != "cli":
                for name in parse_includes(text):
                    if resolve_include(source, name) == PUBLIC_HEADERS.get("lemo/cli/detail/native_rdd_lowering.hpp"):
                        errors.append(f"{source.relative_to(ROOT)}: internal lowering contract belongs to query integration")
            if source_owner == "worker":
                for name in parse_includes(text):
                    if name in {"lemo/native_planning/query.hpp"}:
                        errors.append(f"{source.relative_to(ROOT)}: Worker must consume shared task fragments, not global planning: {name}")
            if source == cancelled_leaf and any(quoted or angled != "stdexcept" for quoted, angled in INCLUDE.findall(text)):
                errors.append(f"{source.relative_to(ROOT)}: Cancelled exception identity must be standard-library-only")
            if source == native_batch_leaf and any(quoted or angled != "memory" for quoted, angled in INCLUDE.findall(text)):
                errors.append(f"{source.relative_to(ROOT)}: native batch cursor must remain an opaque standard-library-only interface")
            if source == diagnostic_leaf and any(quoted or angled not in {"exception", "string", "utility"} for quoted, angled in INCLUDE.findall(text)):
                errors.append(f"{source.relative_to(ROOT)}: compilation diagnostic scope must remain standard-library-only")
            for name in parse_includes(text):
                target = resolve_include(source, name)
                if not is_file(target):
                    errors.append(f"{source.relative_to(ROOT)}: missing include {name}")
                    continue
                try:
                    target_owner = source_owner_for(target)
                except ValueError:
                    errors.append(f"{source.relative_to(ROOT)}: include escapes source tree: {name}")
                    continue
                target_parts = target.relative_to(ROOT).parts
                if (len(source_parts) > 2 and len(target_parts) > 2
                        and source_parts[0] == target_parts[0] == "modules"
                        and source_parts[1] != target_parts[1]
                        and "tests" not in source_parts and "src" in target_parts):
                    errors.append(f"{source.relative_to(ROOT)}: cross-module private include {name}; use the owner's declared header contract")
                # The master uses the remote Worker client, never the Worker implementation.
                client_api = source_owner in {"master", "cluster"} and target == ROOT / WORKER / "include/lemo/worker/client.hpp"
                fingerprint_api = source_owner == "executor" and target == ROOT / "modules/storage/files/include/lemo/storage/immutable_file.hpp"
                # Native NonFatal classification needs only the existing exception
                # identity, never cancellation state/callbacks or a runtime library.
                cancelled_identity = source_owner in {"catalyst", "execution"} and target in {cancelled_leaf, diagnostic_leaf}
                native_batch_api = source_owner in {"catalyst", "execution"} and target == native_batch_leaf
                # Metrics exchange carries an opaque engine-owned batch; RDD only stores the receipt.
                metrics_receipt = source_owner == "rdd" and name == "lemo/common/task_metrics_state.hpp"
                # Only the native metrics tap may observe the actual RDD TaskContext.
                metrics_tap = source == metrics_source and name == "lemo/rdd/task_context.hpp"
                # V2 write preparation uses the existing config exception identity.
                write_exception = source == write_source and name == "lemo/configuration/spark_exception.hpp"
                catalog_engine_adapter = source == catalog_adapter and name == "lemo/executor/executor.hpp"
                # This header belongs to lemo_query_plan_wire, not the pure
                # lemo_query_plan target; only its encoding contract uses wire values.
                query_wire_adapter = source == wire_header and name == "lemo/transport/value_wire.hpp"
                if target_owner == "application" and source_owner != "application":
                    errors.append(f"{source.relative_to(ROOT)}: product assembly must not be a module dependency")
                allowed = (catalog_engine_adapter or target_owner in ALLOWED[source_owner] or client_api or fingerprint_api or cancelled_identity
                           or native_batch_api or metrics_receipt or metrics_tap or write_exception or query_wire_adapter)
                if source_owner not in {"cli", "application"} and not allowed:
                    errors.append(f"{source.relative_to(ROOT)}: {source_owner} must not include {name}")
    # Public compilation results may expose values, but never an RDD/PP graph
    # or the internal lowering API through a transitive include. The configured
    # read application still accepts advanced planning options; it must only
    # hide lowering products/proofs, not those established configuration types.
    result_forbidden = {"lemo/cli/detail/native_rdd_lowering.hpp", "lemo/execution/planning_rdd.hpp",
                        "lemo/execution/spark_plan.hpp", "lemo/catalyst/plans/query_plan.hpp", "lemo/rdd/rdd.hpp"}
    for entry, denied in (("native_read_result.hpp", result_forbidden),
                          ("native_read_planning.hpp", {"lemo/cli/detail/native_rdd_lowering.hpp"})):
        pending = [ROOT / MODULES["cli"] / "include/lemo/cli" / entry]
        denied_paths = {PUBLIC_HEADERS[name] for name in denied if name in PUBLIC_HEADERS}
        seen = set()
        while pending:
            source = pending.pop()
            if source in seen:
                continue
            seen.add(source)
            text = read_text(source)
            for name in parse_includes(text):
                target = resolve_include(source, name)
                if name in denied or target in denied_paths:
                    errors.append(f"public {entry} reaches internal planning/lowering header: {source.relative_to(ROOT)}: {name}")
                if local_file(target):
                    pending.append(target)
    # Product read creation imports only shared_ptr and opaque type declarations.
    # The actual configured read host is reached through the implementation link.
    creation_header = ROOT / MODULES["cli"] / "include/lemo/cli/native_read_application.hpp"
    if any(quoted or angled != "memory" for quoted, angled in INCLUDE.findall(read_text(creation_header))):
        errors.append("product read environment creation header must remain memory-only")
    pending = [p for p in (ROOT / "modules/application/src").rglob("*")
               if p.is_file() and p.suffix in SOURCE_SUFFIXES]
    denied_creation = {PUBLIC_HEADERS[name] for name in (
        "lemo/cli/native_read_planning.hpp", "lemo/cli/native_read_session.hpp",
        "lemo/cli/native_read_contracts.hpp", "lemo/cli/native_adaptive_result_action.hpp") if name in PUBLIC_HEADERS}
    seen = set()
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        for name in parse_includes(read_text(source)):
            target = resolve_include(source, name)
            if target in denied_creation:
                errors.append(f"product reaches configured read environment: {source.relative_to(ROOT)}: {name}")
            if local_file(target):
                pending.append(target)
    product_creation = ROOT / "modules/application/src/cluster.cpp"
    if re.search(r'\b(?:NativeSparkContext|NativeShuffleHostOptions|NoExternalDriverRegistration|native_read_stack_call_site_capture|NativeReadPlanningRoots|NativeReadPlanningConfiguration)\b', read_text(product_creation)):
        errors.append("product native read host construction belongs to query integration")
    # The production frontend's public plan closure cannot pull Stage/Task or
    # physical storage APIs back in through an indirect include.
    pending = [ROOT / "modules/frontend/duckdb/include/lemo/frontend/duckdb.hpp",
               ROOT / "modules/query/plan/include/lemo/plan/native_query.hpp",
               ROOT / "modules/query/plan/include/lemo/plan/source_binding.hpp",
               *[p for frontend in ("frontend", "spark_sql_frontend")
                 for subtree in ("src", "include")
                 for p in (ROOT / MODULES[frontend] / subtree).rglob("*") if p.suffix in SOURCE_SUFFIXES]]
    seen = set()
    forbidden = {"lemo/plan/plan.hpp", "lemo/plan/rdd.hpp", "lemo/protocol/task.hpp",
                 "lemo/protocol/remote_task.hpp"}
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = read_text(source)
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/duckdb/)', text):
            errors.append(f"frontend query contract reaches DuckDB types: {source.relative_to(ROOT)}")
        for name in parse_includes(text):
            if name in forbidden:
                errors.append(f"frontend query contract reaches execution-only header: {name}")
            target = resolve_include(source, name)
            if local_file(target):
                pending.append(target)
    for source in (ROOT / "modules/frontend/postgres/src/pg").glob("*.c"):
        if "LEMO_CLUSTER" in read_text(source):
            errors.append(f"{source.relative_to(ROOT)}: PG integration must use the typed gateway")
    # Value contracts and their text codecs cannot regain an RPC/client dependency
    # through an indirect include. Namespace-only protobuf friends are not imports.
    pure_contracts = [ROOT / MODULES["protocol"] / "src", ROOT / MODULES["protocol"] / "include",
                      ROOT / MODULES["metadata_model"] / "src", ROOT / MODULES["metadata_model"] / "include"]
    pending = [path for base in pure_contracts for path in base.rglob("*")
               if path.suffix in SOURCE_SUFFIXES]
    pending += [ROOT / "modules/foundation/transport/src/endpoint.cpp",
                ROOT / "modules/foundation/transport/include/lemo/transport/endpoint.hpp"]
    seen = set()
    rpc_headers = {"lemo/catalog/metadata_client.hpp", "lemo/transport/client.hpp",
                   "lemo/transport/server.hpp", "lemo/transport/grpc.hpp", "lemo/transport/value_wire.hpp"}
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = read_text(source)
        if re.search(r'#\s*include\s*[<"](?:grpc|google/protobuf|[^">]*\.pb\.h)', text):
            errors.append(f"pure value contract reaches generated/RPC header: {source.relative_to(ROOT)}")
        for name in parse_includes(text):
            target = resolve_include(source, name)
            if name in rpc_headers or target.is_relative_to(ROOT / MODULES["protocol_wire"]):
                errors.append(f"pure value contract reaches client/wire adapter: {source.relative_to(ROOT)}: {name}")
            if local_file(target):
                pending.append(target)
    # Compilation APIs/implementations cannot acquire runtime role headers,
    # including through a private relative include or a compatibility aggregate.
    pending = [path for module in ("compilation", "physical_compilation", "adaptive_contracts", "adaptive_statistics", "adaptive_native", "query_handoff")
               for subtree in ("src", "include")
               for path in (ROOT / MODULES[module] / subtree).rglob("*")
               if path.is_file() and path.suffix in SOURCE_SUFFIXES]
    seen = set()
    runtime_root = ROOT / MODULES["master"]
    forbidden_compiler_headers = {"lemo/transport/client.hpp", "lemo/transport/server.hpp",
        "lemo/transport/grpc.hpp", "lemo/transport/value_wire.hpp", "lemo/executor/executor.hpp"}
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = read_text(source)
        if re.search(r'#\s*include\s*[<"](?:grpc|google/protobuf|[^">]*\.pb\.h)', text):
            errors.append(f"static physical compiler reaches RPC header: {source.relative_to(ROOT)}")
        for name in parse_includes(text):
            target = resolve_include(source, name)
            if (target.is_relative_to(runtime_root) or name in forbidden_compiler_headers or
                    name.startswith(("lemo/worker/", "lemo/catalog/", "lemo/execution/", "lemo/native_planning/"))):
                errors.append(f"query compilation/adaptive code reaches runtime/adapter header: {source.relative_to(ROOT)}: {name}")
            if local_file(target):
                pending.append(target)
    # Fact-only APIs must not grow candidate or observer dependencies indirectly.
    for module, forbidden_roots in (("query_handoff", ("adaptive_native", "compilation", "adaptive_statistics")),
                                    ("adaptive_contracts", ("adaptive_statistics", "adaptive_native", "compilation")),
                                    ("adaptive_statistics", ("adaptive_native", "compilation"))):
        pending = [p for subtree in ("src", "include") for p in (ROOT / MODULES[module] / subtree).rglob("*")
                   if p.is_file() and p.suffix in SOURCE_SUFFIXES]
        seen = set()
        while pending:
            source = pending.pop()
            if source in seen:
                continue
            seen.add(source)
            for name in parse_includes(read_text(source)):
                target = resolve_include(source, name)
                if any(target.is_relative_to(ROOT / MODULES[root]) for root in forbidden_roots):
                    errors.append(f"adaptive facts/statistics reach candidate/compiler API: {source.relative_to(ROOT)}: {name}")
                if local_file(target):
                    pending.append(target)
    # Shared/ordinary observers must not import source-registry or controller
    # internals indirectly. Their only shared state description stays private.
    observer_root = ROOT / "modules/query/integration/src/aqe_observer"
    shared = observer_root / "internal.hpp"
    for base in (ROOT / "modules/query/integration/src", ROOT / "modules/query/integration/include"):
        for source in base.rglob("*"):
            if not source.is_file() or source.suffix not in SOURCE_SUFFIXES:
                continue
            for name in parse_includes(read_text(source)):
                if resolve_include(source, name) == shared and not source.is_relative_to(observer_root):
                    errors.append(f"AQE observer private header escapes its owner: {source.relative_to(ROOT)}")
    pending = [observer_root / name for name in ("internal.hpp", "common.cpp", "observer.cpp", "task_plan.cpp")]
    seen = set()
    source_only = {"lemo/cli/native_source_aqe_observer.hpp", "lemo/cli/native_adaptive_spark_plan.hpp",
                   "lemo/cli/native_source_replan.hpp", "lemo/cli/native_adaptive_result_action.hpp",
                   "lemo/cli/detail/native_rdd_lowering.hpp"}
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        for name in parse_includes(read_text(source)):
            target = resolve_include(source, name)
            if target in {PUBLIC_HEADERS.get(value) for value in source_only} or target == observer_root / "source_observer.cpp":
                errors.append(f"ordinary/shared AQE observer reaches source controller: {source.relative_to(ROOT)}: {name}")
            if local_file(target):
                pending.append(target)
    # Compile-local RDD records cannot become a product/public contract. Resolve
    # relative includes as well, including private .inc hops.
    graph_root = ROOT / "modules/query/integration/src/rdd_graph"
    graph_records = {graph_root / name for name in ("region_records.hpp", "input_analysis.hpp",
        "encoding_records.hpp", "computation_records.hpp", "column_facts.hpp", "column_binding.hpp",
        "read_domains.hpp", "region_analysis.hpp")}
    graph_compiler = graph_root.parent / "native_rdd_graph_compiler.hpp"
    graph_owners = {graph_root.parent / "native_rdd_execution.cpp",
                    graph_root.parent / "native_rdd_lowering.cpp",
                    graph_root.parent / "native_rdd_execution_internal.hpp"}
    for base in (ROOT / "modules/query/integration/src", ROOT / "modules/query/integration/include"):
        for source in base.rglob("*"):
            if not source.is_file() or source.suffix not in SOURCE_SUFFIXES:
                continue
            for name in parse_includes(read_text(source)):
                if resolve_include(source, name) in graph_records | {graph_compiler} and not (
                        source.is_relative_to(graph_root) or source in graph_owners):
                    errors.append(f"RDD graph private header escapes its owner: {source.relative_to(ROOT)}")
    pending = [graph_root / name for name in ("input_analysis.hpp", "input_analysis.cpp", "column_facts.cpp", "column_binding.cpp", "computations.cpp", "read_domains.cpp")]
    seen = set()
    graph_denied = {PUBLIC_HEADERS[name] for name in (
        "lemo/cli/native_read_planning.hpp", "lemo/cli/native_source_aqe_observer.hpp",
        "lemo/cli/native_adaptive_spark_plan.hpp", "lemo/cli/native_source_replan.hpp",
        "lemo/cli/native_adaptive_result_action.hpp") if name in PUBLIC_HEADERS}
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        for name in parse_includes(read_text(source)):
            target = resolve_include(source, name)
            if target in graph_denied or any(target.is_relative_to(ROOT / MODULES[owner]) for owner in ("master", "worker")):
                errors.append(f"RDD graph compile helper reaches controller/runtime: {source.relative_to(ROOT)}: {name}")
            if local_file(target):
                pending.append(target)
    # Leaf input/read contracts and column semantics cannot regain the removed
    # computation/attachment umbrella through a private relative include.
    for entry, forbidden, denied in (
        ("input_analysis.hpp", {"encoding_records.hpp", "computation_records.hpp", "column_facts.hpp", "column_binding.hpp", "read_domains.hpp"},
         {"lemo/cli/native_job_compilation.hpp", "lemo/cli/native_aqe_observer.hpp", "lemo/native_planning/aggregate_state_binding.hpp"}),
        ("read_domains.hpp", {"input_analysis.hpp", "computation_records.hpp", "column_facts.hpp", "column_binding.hpp", "encoding_records.hpp"}, set()),
        ("column_facts.cpp", {"computation_records.hpp", "input_analysis.hpp", "read_domains.hpp"}, {"lemo/cli/native_job_compilation.hpp", "lemo/cli/native_aqe_observer.hpp"}),
        ("column_binding.cpp", {"computation_records.hpp", "input_analysis.hpp", "read_domains.hpp"}, {"lemo/cli/native_job_compilation.hpp", "lemo/cli/native_aqe_observer.hpp"})):
        pending, seen = [graph_root / entry], set()
        denied_paths = {graph_root / name for name in forbidden} | {PUBLIC_HEADERS[name] for name in denied if name in PUBLIC_HEADERS}
        while pending:
            source = pending.pop()
            if source in seen:
                continue
            seen.add(source)
            for name in parse_includes(read_text(source)):
                target = resolve_include(source, name)
                if target in denied_paths:
                    errors.append(f"RDD graph narrow collaborator reaches unrelated record: {entry}: {source.relative_to(ROOT)}: {name}")
                if local_file(target):
                    pending.append(target)
    # The legacy model/codecs are independent of Catalog roles and engine IO.
    # Resolve targets rather than comparing spelling so relative edges count.
    entries = [ROOT / "modules/catalog/model/include/lemo/catalog/catalog_model.hpp",
               ROOT / "modules/query/integration/include/lemo/cli/query_write_preparation.hpp"]
    denied_names = {"lemo/catalog/catalog.hpp", "lemo/catalog/catalog_service.hpp",
                    "lemo/catalog/catalog_client.hpp", "lemo/catalog/catalog_rpc_service.hpp",
                    "lemo/catalog/metadata_client.hpp", "lemo/executor/executor.hpp",
                    "lemo/storage/storage.hpp", "lemo/storage/file_io_engine.hpp", "lemo/transaction/internal.hpp",
                    "lemo/transport/client.hpp", "lemo/transport/server.hpp", "lemo/transport/grpc.hpp"}
    denied_paths = {PUBLIC_HEADERS[name] for name in denied_names if name in PUBLIC_HEADERS}
    for entry in entries:
        pending, seen = [entry], set()
        while pending:
            source = pending.pop()
            if source in seen:
                continue
            seen.add(source)
            text = read_text(source)
            if re.search(r'#\s*include\s*[<"](?:duckdb|grpc|google/protobuf|[^">]*\.pb\.h)', text):
                errors.append(f"narrow catalog/write contract reaches engine/RPC header: {source.relative_to(ROOT)}")
            for name in parse_includes(text):
                target = resolve_include(source, name)
                if name in denied_names or target in denied_paths:
                    errors.append(f"narrow catalog/write contract reaches implementation: {source.relative_to(ROOT)}: {name}")
                if local_file(target):
                    pending.append(target)
    product = ROOT / "modules/application/src/cluster.cpp"
    if re.search(r'\b(?:prepare_managed_iceberg_target|make_cluster_metadata_write|plan_table_output|InternalTransaction|SchemaControlRequest|SchemaControlResponse)\b', read_text(product)):
        errors.append("application write/DDL flow belongs to query integration: modules/application/src/cluster.cpp")
    # Plain file access must stay independent of the optional native scan
    # capability, including relative .inc hops and forward engine declarations.
    file_io_core = [ROOT / "modules/storage/files/include/lemo/storage/file_io.hpp",
                    ROOT / "modules/storage/files/src/file_io.cpp"]
    for entry in file_io_core:
        pending, seen = [entry], set()
        while pending:
            source = pending.pop()
            if source in seen:
                continue
            seen.add(source)
            text = read_text(source)
            if re.search(r'\b(?:DuckDBExecutor|DuckDBFileIO|S3FileIO|HdfsFileIO|configure_file_io_engine)\b', text) or re.search(
                    r'#\s*include\s*[<"](?:duckdb|lemo/executor/)', text):
                errors.append(f"plain FileIO reaches native scan capability: {source.relative_to(ROOT)}")
            for name in parse_includes(text):
                target = resolve_include(source, name)
                if local_file(target):
                    pending.append(target)
    pending, seen = [ROOT / "modules/storage/files/src/file_io_binding.cpp"], set()
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = read_text(source)
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/executor/)', text):
            errors.append(f"FileIO capability binding imports engine implementation: {source.relative_to(ROOT)}")
        for name in parse_includes(text):
            target = resolve_include(source, name)
            if local_file(target):
                pending.append(target)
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
        text = read_text(source)
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/executor)', text):
            errors.append(f"Shuffle core reaches engine dependency: {source.relative_to(ROOT)}")
        for name in parse_includes(text):
            target = resolve_include(source, name)
            if local_file(target):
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
        text = read_text(source)
        if re.search(r'#\s*include\s*[<"](?:duckdb|lemo/(?:plan|table|storage|executor|optimizer))', text):
            errors.append(f"Statistics facts reach a format/plan/engine dependency: {source.relative_to(ROOT)}")
        for name in parse_includes(text):
            target = resolve_include(source, name)
            if local_file(target):
                pending.append(target)
    # The normal Stage compiler and fragment executor must stay independent of
    # operation-specific compatibility payloads. Dispatch/codec adapters own them.
    for name in ("modules/query/lowering/physical/src/physical_stages.cpp", "modules/query/lowering/physical/src/output.cpp", str(WORKER / "src/fragment_execution.cpp")):
        source = ROOT / name
        text = read_text(source)
        if re.search(r"(?:\.|->)legacy\b|\blocal_sql\b", text):
            errors.append(f"{name}: normal computation reaches SQL compatibility fields")
        operations = set(re.findall(r"TaskOperation::(\w+)", text))
        if operations - {"LocalPlan"}:
            errors.append(f"{name}: normal computation depends on dedicated task operations")
    # The resident PG frontend prepares only native Query envelopes. Historical
    # public wire readers remain available to explicit local artifact execution.
    pg_adapter = ROOT / "modules/frontend/postgres/src/pg/plan_adapter.c"
    pg_text = read_text(pg_adapter)
    retired = re.findall(r"\b(?:lemo_pg_convert_query|convert_scope|normalize_numeric|GraphBuild|graph_plan|lemo_pg_adapt_graph)\b", pg_text)
    if retired or re.search(r"LEMO_NATIVE_QUERY_[23]\b", pg_text):
        errors.append("modules/frontend/postgres/src/pg/plan_adapter.c: retired PG business-plan generator/cache shell returned")
    # The CLI composes the compiler; it must not inspect or reconstruct native
    # programs. Eligibility and port/envelope adaptation belong to the bridge.
    entry = ROOT / "modules/query/integration/src/sql_execution.cpp"
    if re.search(r"\b(?:decode_native_region|make_native_region|NativeTaskRegion)\b", read_text(entry)):
        errors.append("modules/query/integration/src/sql_execution.cpp: native program inspection belongs to native_planning")
    errors.extend(build_ownership_errors())
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"PASS module ownership and include boundaries ({count} source/header files)")
    return 0


def build_ownership_errors():
    errors = []
    # Each implementation has one build owner; moving a file must not silently
    # leave it unbuilt or compile it into two role libraries.
    references = []
    cmake_files = [ROOT / "CMakeLists.txt", *sorted((ROOT / "cmake").glob("*.cmake")),
                   *sorted((ROOT / "modules").rglob("*.cmake")),
                   *sorted((ROOT / "modules").rglob("CMakeLists.txt")),
                   *sorted((ROOT / "tests/registration").glob("*.cmake"))]
    for cmake_file in cmake_files:
        text = cmake_file.read_text()
        for declaration in re.findall(r"include\((modules/[^)\s]+)\)", text):
            if not (ROOT / declaration).is_file():
                errors.append(f"{cmake_file.relative_to(ROOT)}: missing module declaration {declaration}")
        declarations = text.replace("${LEMO_ROOT}/", "").replace("${CMAKE_SOURCE_DIR}/", "")
        for name in re.findall(r"(?<![\w./-])(?:[\w.-]+/)*src/[\w/.-]+\.(?:cpp|c)\b", declarations):
            # Module declarations are included in the root directory scope;
            # the independent service CMake projects retain their own scope.
            base = ROOT if (cmake_file.parent == ROOT / "cmake" or cmake_file.suffix == ".cmake") else cmake_file.parent
            references.append(str((base / name).resolve().relative_to(ROOT)))
    sources = {str(path.relative_to(ROOT)) for base in (ROOT / module / "src" for module in MODULES.values())
               for path in base.rglob("*") if path.suffix in {".cpp", ".c"}}
    reference_counts = Counter(references)
    for source in sorted(sources | set(reference_counts)):
        occurrences = reference_counts[source]
        isolated_foundations = {
            "modules/foundation/common/src/statistics.cpp",
            "modules/foundation/common/src/query_trace.cpp", "modules/foundation/common/src/rpc_trace_context.cpp", "modules/foundation/common/src/schema.cpp", "modules/foundation/common/src/async_log.cpp", "modules/catalog/model/src/metadata_model.cpp",
            "modules/catalog/metastore/src/metadata_rpc_client.cpp", "modules/catalog/metastore/src/metadata_wire.cpp", "modules/foundation/transport/src/value_wire.cpp",
            "modules/foundation/common/src/fingerprint.cpp", "modules/storage/files/src/immutable_file.cpp", "modules/storage/files/src/hdfs.cpp",
            "modules/storage/files/src/hdfs_native_backend.cpp", "modules/storage/files/src/hdfs_writer.cpp",
            "modules/storage/files/src/s3_write.cpp", "modules/storage/files/src/uri.cpp",
            "modules/foundation/transport/src/endpoint.cpp", "modules/foundation/transport/src/client.cpp", "modules/foundation/transport/src/server.cpp", "modules/foundation/transport/src/rpc_pool.cpp", "modules/foundation/transport/src/rpc_trace.cpp",
        }
        expected = 2 if source in isolated_foundations else 1
        if source not in sources or occurrences != expected:
            errors.append(f"{source}: expected {expected} CMake toolchain owner(s), found {occurrences}")
    return errors


if __name__ == "__main__":
    raise SystemExit(main())
