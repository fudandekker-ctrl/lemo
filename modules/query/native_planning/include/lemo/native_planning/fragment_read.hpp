#pragma once

#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/plan/source_partitions.hpp"

namespace lemo {

// Common shape and pinned binding check. Does not infer task count.
bool supports_fragment_job(const NativeQuery &, const TableCatalog &);

// Internal read compiler for already authorized, pinned sources. The caller
// retains the read lease through execution. No SQL parsing or catalog lookup.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy = JoinStrategy::Auto);

// The application supplies the scan policy. It runs once per source while
// expanding tasks. The Job retains the resulting proof, never the provider.
// An optimized empty result has no scan to expand. Return nullopt before
// requesting splits in that case only. Binding and compilation errors propagate.
std::optional<ExecutionPlan> try_compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, std::shared_ptr<const ExecutionPlanValidation> &validation,
    const physical::SourceDomainSplitProvider &split, std::optional<TaskMetricsBinding> output_rows = {},
    const NativePlanningCancellation &cancellation = {}, JoinStrategy strategy = JoinStrategy::Auto,
    bool reuse_hash_partitioning = true);

} // namespace lemo
