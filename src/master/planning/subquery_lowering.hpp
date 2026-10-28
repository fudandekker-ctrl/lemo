#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
// Mandatory semantic lowering, independent of optional optimization switches.
BoundPlan lower_bound_subqueries(const BoundPlan &plan);
}
