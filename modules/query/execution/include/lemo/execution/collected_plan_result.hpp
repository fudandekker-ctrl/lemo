#pragma once
#include "lemo/catalyst/plans/logical/local_relation.hpp"
namespace lemo::execution {
// Native adaptation of SparkPlan.executeCollect's completed InternalRow array.
// One immutable data role is shared by plan, subquery and command results.
// It is neither a future, a result publication nor an Attempt-selection owner.
class CollectedPlanResult final : public PlanningHeapObject {
    struct GCArgs { cppgc::Member<const catalyst::LocalRelationData> data; };
    friend struct catalyst::NodeFactory<CollectedPlanResult>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const catalyst::LocalRelationData> data) {
        if (!data) throw std::invalid_argument("collected plan result requires completed native data");
        return {access.member(data)};
    }
public:
    using Ptr = PlanningBorrow<const CollectedPlanResult>;
    using IteratorPtr = NativeBatchIteratorPtr;
    // Explicitly known-empty output only. This is not an execution fallback:
    // it retains the declared native types without a query, RDD or engine job.
    static Ptr empty(const std::vector<catalyst::AttributePtr> &);
    CollectedPlanResult(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), data_(args.data) {}
    PlanningBorrow<const catalyst::LocalRelationData> data() const { return catalyst::CurrentAccess::get().local(data_); }
    uint64_t row_count() const { return data()->row_count(); }
    const duckdb::vector<duckdb::LogicalType> &types() const { return data()->types(); }
    Ptr slice(uint64_t offset, uint64_t count) const;
    Ptr take(int32_t) const;
    Ptr tail(int32_t) const;
    IteratorPtr to_iterator() const {
        auto cursor = data()->to_iterator();
        if (!cursor) throw std::logic_error("completed result provider returned no native batch iterator");
        return cursor;
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); visitor->Trace(data_); }
private:
    cppgc::Member<const catalyst::LocalRelationData> data_;
};
} // namespace lemo::execution
