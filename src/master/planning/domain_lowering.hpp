#pragma once
#include "cspark/plan/bound_plan.hpp"
#include <functional>
#include <map>
#include <set>
namespace cspark {
// Resolve one lexical producer after its caller's captures have been bound.
// The callback lowers nested producers in the freshly instantiated scope.
struct DomainRelation {
    uint32_t root=0;
    Schema keys;
    std::optional<ColumnField> error={};
};
struct ScopedDomainScope {
    uint32_t domain=0;
    Schema keys;
    std::function<DomainRelation(uint32_t)> instantiate;
    std::function<DomainRelation(const DomainRelation &)> summarize;
};
struct ScopedDomainContext {
    std::map<uint32_t,ScopedDomainScope> scopes;
    std::map<uint32_t,std::map<uint32_t,size_t>> lineage;
    std::map<std::pair<uint32_t,uint32_t>,DomainRelation> shared,barriers;
    std::set<uint32_t> lookup_joins;
};
using DomainNestedLowerer = std::function<Expression(const Expression &, uint32_t &)>;
Expression lower_domain_subquery(BoundOperatorGraph &graph,
    const BoundScalarSubquery &query, const Expression &marker, uint32_t &outer,
    const DomainNestedLowerer &nested = {},ScopedDomainContext *context=nullptr);
}
