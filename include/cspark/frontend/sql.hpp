#pragma once
#include "cspark/plan/bound_plan.hpp"

namespace cspark {
// The sole SQL frontend: real PG analyze/rewrite/planner -> owned BoundPlan.
// Exactly one registered source. Unsupported SQL is rejected without fallback.
BoundPlan bind_sql(const std::string &sql, const TableCatalog &tables);
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables,
                          uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);
} // namespace cspark
