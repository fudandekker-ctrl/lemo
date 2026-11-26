// Spark 4.0.1 MergeScalarSubqueries.scala, fixed 29434ea; Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
namespace lemo::catalyst {
// Native counterpart of supportsHashAggregate / supportsObjectHashAggregate.
// These are implementation facts, not a second physical aggregate chooser.
// Unknown never means Sort: it must refuse structural aggregate merging.
class ScalarSubqueryAggregateSupport : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const ScalarSubqueryAggregateSupport>;
    enum class Implementation { Hash, ObjectHash, Sort };
    virtual std::optional<Implementation> implementation(PlanningBorrow<const Aggregate>) const = 0;
protected:
    explicit ScalarSubqueryAggregateSupport(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class MergeScalarSubqueries final : public Rule<LogicalPlan> {
public:
    using BindStruct = PlanningClosure<PlanningBorrow<const CreateNamedStruct>(const PlanningBorrow<const CreateNamedStruct> &)>;
private:
    using StoredBinder = typename FieldCodec<BindStruct>::Stored;
    struct GCArgs { StoredBinder binder; cppgc::Member<const ScalarSubqueryAggregateSupport> support; };
    friend struct NodeFactory<MergeScalarSubqueries>;
    static GCArgs prepare(PlanningOwnerAccess &access, BindStruct binder = {}, ScalarSubqueryAggregateSupport::Ptr support = {}) {
        return {FieldCodec<BindStruct>::store(access, binder), access.member(support)};
    }
    class State;
public:
    MergeScalarSubqueries(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.catalyst.optimizer.MergeScalarSubqueries"),
          binder_(std::move(args.binder)), support_(args.support) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor); PlanningFieldTraits<StoredBinder>::trace(visitor, binder_); visitor->Trace(support_);
    }
private:
    const StoredBinder binder_;
    cppgc::Member<const ScalarSubqueryAggregateSupport> support_;
};
} // namespace lemo::catalyst
