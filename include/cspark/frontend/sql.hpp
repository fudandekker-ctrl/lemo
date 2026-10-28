#pragma once
#include "cspark/plan/bound_plan.hpp"

namespace cspark {
// Resident PG analyze/rewrite/planner -> owned BoundPlan through libpq.
// CSPARK_FRONTEND_DSN selects the official resident service.
// One or two registered sources; inner equi Join includes self Join.
// Unsupported SQL is rejected without fallback.
BoundPlan bind_sql(const std::string &sql, const TableCatalog &tables);
} // namespace cspark
