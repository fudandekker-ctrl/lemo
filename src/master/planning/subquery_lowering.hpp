#pragma once
#include "cspark/plan/bound_plan.hpp"
#include <set>
namespace cspark {
struct SubqueryLoweringResult {
    BoundPlan plan;
    // Master-owned proof: RHS has exactly one row, preserving the left bag.
    std::set<uint32_t> passthrough_joins;
    // A NULL-safe domain lookup matches at most one grouped RHS row.
    std::set<uint32_t> lookup_joins;
};
SubqueryLoweringResult lower_bound_subqueries_with_demand(const BoundPlan &plan);
// Mandatory semantic lowering, independent of optional optimization switches.
BoundPlan lower_bound_subqueries(const BoundPlan &plan);
}
