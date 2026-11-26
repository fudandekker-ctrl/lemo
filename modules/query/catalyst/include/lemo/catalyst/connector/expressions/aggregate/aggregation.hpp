// Spark 4.0.1 Aggregation.java, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/expressions/aggregate/aggregate_func.hpp"
namespace lemo::catalyst::connector::aggregate {
// Grouping columns precede aggregate columns in a provider's scan output.
// Both arrays retain source order; this describes a call, not aggregate state.
class Aggregation final : public execution::PlanningHeapObject {
    using StoredAggregates = std::vector<cppgc::Member<const AggregateFunc>>;
    using StoredGroups = std::vector<cppgc::Member<const connector::Expression>>;
    struct GCArgs { StoredAggregates aggregates; StoredGroups groups; };
    friend struct catalyst::NodeFactory<Aggregation>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<AggregateFunc::Ptr> aggregates,
            connector::Expression::Children groups) {
        StoredAggregates stored_aggregates;
        StoredGroups stored_groups;
        for (const auto &aggregate : aggregates) {
            if (!aggregate) throw std::invalid_argument("null aggregate descriptor");
            stored_aggregates.push_back(access.member(aggregate));
        }
        for (const auto &group : groups) {
            if (!group) throw std::invalid_argument("null grouping descriptor");
            stored_groups.push_back(access.member(group));
        }
        return {std::move(stored_aggregates), std::move(stored_groups)};
    }
public:
    using Ptr = PlanningBorrow<const Aggregation>;
    Aggregation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), aggregates_(std::move(args.aggregates)), groups_(std::move(args.groups)) {}
    std::vector<AggregateFunc::Ptr> aggregate_expressions() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredAggregates>::read(access, aggregates_);
    }
    connector::Expression::Children group_by_expressions() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredGroups>::read(access, groups_);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        for (const auto &aggregate : aggregates_) visitor->Trace(aggregate);
        for (const auto &group : groups_) visitor->Trace(group);
    }
private:
    const StoredAggregates aggregates_;
    const StoredGroups groups_;
};
} // namespace lemo::catalyst::connector::aggregate
