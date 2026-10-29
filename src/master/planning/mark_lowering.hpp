#pragma once
#include "cspark/plan/bound_plan.hpp"
#include <set>
namespace cspark {
// Lower one independent quantified predicate at its actual consumer. Repeated
// consumers clone private RHS nodes; explicit shared roots retain their identity.
Expression lower_bound_mark_subquery(BoundPlan &plan, const BoundScalarSubquery &query,
    const Expression &marker, LocalPlanNode &consumer, std::set<uint32_t> &used);
}
