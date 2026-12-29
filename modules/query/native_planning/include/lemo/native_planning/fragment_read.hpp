#pragma once

#include "lemo/native_planning/query.hpp"

namespace lemo {

// Internal read compiler for already authorized, pinned sources. The caller
// retains the read lease through execution. No SQL parsing or catalog lookup.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy = JoinStrategy::Auto);

// The Job adapter retains the compiler's validation for the entire action.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, std::shared_ptr<const ExecutionPlanValidation> &validation,
    std::optional<TaskMetricsBinding> output_rows = {});

} // namespace lemo
