#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
// Preserve PG's ProjectSet position relative to grouping, DISTINCT and LIMIT.
BoundPlan lower_bound_project_sets(const BoundPlan &plan);
}
