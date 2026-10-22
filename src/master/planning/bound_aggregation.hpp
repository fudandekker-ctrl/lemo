#pragma once
#include "cspark/plan/bound_plan.hpp"

namespace cspark {
ExecutionPlan lower_bound_aggregation(const BoundPlan &, const TableDefinition &, uint32_t);
} // namespace cspark
