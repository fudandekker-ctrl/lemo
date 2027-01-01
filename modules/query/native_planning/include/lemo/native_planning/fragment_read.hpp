#pragma once

#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/plan/source_partitions.hpp"

namespace lemo {

// Check request structure and pinned inputs before binding the DuckDB plan.
bool has_fragment_inputs(const NativeQuery &, const TableCatalog &);

// Internal read compiler for already authorized, pinned sources. The caller
// retains the read lease through execution. No SQL parsing or catalog lookup.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy = JoinStrategy::Auto);

// The application supplies the scan policy. It runs once per source while
// expanding tasks. The Job retains the resulting proof, never the provider.
// A projection outside the admitted LP subset or an optimized-away scan
// returns nullopt before splits. Binding and compilation errors propagate.
std::optional<ExecutionPlan> try_compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, std::shared_ptr<const ExecutionPlanValidation> &validation,
    const physical::SourceDomainSplitProvider &split, std::optional<TaskMetricsBinding> output_rows = {},
    const NativePlanningCancellation &cancellation = {}, JoinStrategy strategy = JoinStrategy::Auto,
    bool reuse_hash_partitioning = true);

} // namespace lemo
