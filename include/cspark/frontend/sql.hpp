#pragma once
#include "cspark/plan/bound_plan.hpp"

namespace cspark {
// The sole SQL frontend: real PG analyze/rewrite/planner -> owned BoundPlan.
// One or two registered sources; inner equi Join includes self Join.
// Unsupported SQL is rejected without fallback.
BoundPlan bind_sql(const std::string &sql, const TableCatalog &tables);
} // namespace cspark
