#pragma once
#include "cspark/plan/bound_plan.hpp"
#include <set>
#include <map>
namespace cspark {
struct SubqueryPrefixProof {
    uint32_t input=0;
    ColumnField ordinal;
};
struct PendingSubqueryDemand {
    BoundPlan plan;
    std::map<uint32_t,SubqueryPrefixProof> consumers;
};
// Before domain joins can reorder an outer bag, freeze only a proven finite
// scalar consumer's original prefix. Its ordinal is restored after lookups.
PendingSubqueryDemand lower_pending_subquery_demand(const BoundPlan &plan);
// Mandatory consumer-demand lowering after subquery semantics are resolved.
BoundPlan lower_semantic_demand(const BoundPlan &plan, const std::set<uint32_t> &passthrough_joins = {},
    std::optional<bool> raw_admission = std::nullopt);
}
