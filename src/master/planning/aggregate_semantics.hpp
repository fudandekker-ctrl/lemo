#pragma once
#include "cspark/plan/bound_plan.hpp"

namespace cspark {
// Mandatory adopted aggregate semantics, before optional optimization/partial
// aggregation. The input retains aggregate calls rather than chosen states.
BoundPlan lower_bound_aggregate_semantics(const BoundPlan &plan);
} // namespace cspark
