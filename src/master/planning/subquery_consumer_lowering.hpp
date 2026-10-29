#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
BoundPlan lower_bound_subquery_consumers(const BoundPlan &plan);
}
