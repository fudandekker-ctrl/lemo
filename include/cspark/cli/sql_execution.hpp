#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/native_planning/query.hpp"

namespace cspark {
// Entry-owned injection of master policy; no role state or runtime authority.
ExecutionPlan compile_native_query(const NativeQuery &, const TableCatalog &, uint32_t buckets,
    const NativePlanningOptions & = {});
NativePlanningOptions native_entry_options(JoinStrategy strategy = JoinStrategy::Auto,
                                          ScanPlanningOptions scan = {}, NativeOptimizerOptions optimizer = {});
} // namespace cspark
