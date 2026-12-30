#pragma once

#include "lemo/native_planning/query.hpp"
#include "lemo/plan/source_partitions.hpp"

namespace lemo {

// Common shape and pinned binding check. Does not infer task count.
bool supports_fragment_projection(const NativeQuery &, const TableCatalog &);

// Synchronous, read-only check for the isolated projection Job. Unsupported
// reads return false. Invalid bindings, metadata and split coverage throw.
bool fragment_projection_eligible(const NativeQuery &, const TableCatalog &,
    const physical::SourceDomainSplitProvider &);

// Internal read compiler for already authorized, pinned sources. The caller
// retains the read lease through execution. No SQL parsing or catalog lookup.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy = JoinStrategy::Auto);

// The Job adapter retains the compiler's validation for the entire action.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, std::shared_ptr<const ExecutionPlanValidation> &validation,
    std::optional<TaskMetricsBinding> output_rows = {});

} // namespace lemo
