#pragma once
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/plan.hpp"

namespace cspark {
// PG Query values -> DuckDB parsed nodes -> native Binder/Planner -> automatic Stages.
ExecutionPlan compile_native_query(const BoundPlan &query, const TableCatalog &fixed, uint32_t buckets);
} // namespace cspark
