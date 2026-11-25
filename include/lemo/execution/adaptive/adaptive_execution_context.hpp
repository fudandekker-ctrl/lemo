// C++ adaptation of Spark 4.0.1 AdaptiveSparkPlanExec.scala (fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e), AdaptiveExecutionContext.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include <unordered_set>

namespace lemo::execution::adaptive {
// Shared by one query and its subqueries, and accessed only on its planning
// owner. Reuse records retain plans, never selected outputs or Attempt state.
class AdaptiveExecutionContext final : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const AdaptiveExecutionContext>;
    QueryExecutionSession::Ptr session() const;
    PlanningBorrow<const QueryExecution> query_execution() const;
    PlanningBorrow<const BaseSubqueryExec> find_subquery(SparkPlan::Ptr canonical) const;
    PlanningBorrow<const BaseSubqueryExec> cache_subquery(SparkPlan::Ptr canonical,
        PlanningBorrow<const BaseSubqueryExec>) const;
    PlanningBorrow<const ExchangeQueryStageExec> find_stage(SparkPlan::Ptr canonical) const;
    PlanningBorrow<const ExchangeQueryStageExec> cache_stage(SparkPlan::Ptr canonical,
        PlanningBorrow<const ExchangeQueryStageExec>) const;
    // Native selected-output invalidation evicts reuse, never rewrites the
    // historical publication shared by existing Stage instances.
    void evict_stage(MaterializationOutcome::Ptr) const;
    bool record_shuffle_id(int32_t) const;
    bool contains_shuffle_id(int32_t) const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    template<class T> using Cache = std::vector<std::pair<cppgc::Member<const SparkPlan>, cppgc::Member<const T>>>;
    using GCArgs = std::tuple<cppgc::Member<const QueryExecutionSession>, cppgc::Member<const QueryExecution>,
        Cache<BaseSubqueryExec>, Cache<ExchangeQueryStageExec>, std::unordered_set<int32_t>>;
    friend struct catalyst::NodeFactory<AdaptiveExecutionContext>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, PlanningBorrow<const QueryExecution>);
public:
    AdaptiveExecutionContext(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args)) {}
private:
    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, cppgc::Member<const QueryExecution>,
        Cache<BaseSubqueryExec>, Cache<ExchangeQueryStageExec>, std::unordered_set<int32_t>> fields_;
};
} // namespace lemo::execution::adaptive
