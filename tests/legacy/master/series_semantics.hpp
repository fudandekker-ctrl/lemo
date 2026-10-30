#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
Expression fold_bound_series_expression(const Expression &expression,unsigned depth=0);
BoundPlan lower_bound_series_semantics(const BoundPlan &plan);
}
