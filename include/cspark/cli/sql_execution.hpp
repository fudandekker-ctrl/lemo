#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/native_planning/query.hpp"

namespace cspark {
// Entry-owned injection of master policy; no role state or runtime authority.
NativePlanningOptions native_entry_options(JoinStrategy strategy = JoinStrategy::Auto,
                                          ScanPlanningOptions scan = {}, NativeOptimizerOptions optimizer = {});
ExecutionPlan compile_native_entry(const BoundPlan &query, const TableCatalog &tables,
                                   uint32_t partitions = 2, const NativePlanningOptions &options = native_entry_options());
// Normal saved-plan compilation accepts native artifacts only; never falls back.
ExecutionPlan compile_entry_plan(const BoundPlan &query, const TableCatalog &tables,
                                 uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto,
                                 ScanPlanningOptions scan = {});
// Entry-layer convenience composition of frontend binding and master planning.
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables,
                          uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
} // namespace cspark
