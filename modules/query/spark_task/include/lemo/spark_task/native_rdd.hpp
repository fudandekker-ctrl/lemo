// Native RDD cores and owner-local planning attachments have separate roles.
#pragma once
#include "lemo/spark_task/native_rdd_core.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/execution/subquery_exec.hpp"
namespace lemo {
class NativePartitionCoalescer : public execution::PlanningHeapObject {
public:
    using Group = NativePartitionGroup;
    using Groups = NativePartitionGroups;
    virtual ~NativePartitionCoalescer() = default;
    virtual Groups coalesce(int32_t requested, const rdd::RDDNode::Partitions &) const = 0;
protected:
    explicit NativePartitionCoalescer(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class NativeContiguousPartitionCoalescer final : public NativePartitionCoalescer {
    friend struct catalyst::NodeFactory<NativeContiguousPartitionCoalescer>;
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    NativeContiguousPartitionCoalescer(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept
        : NativePartitionCoalescer(access) {}
    void Trace(cppgc::Visitor *visitor) const override { NativePartitionCoalescer::Trace(visitor); }
    Groups coalesce(int32_t requested, const rdd::RDDNode::Partitions &) const override;
};
class NativeSparkPlanRDDBackend final : public execution::SparkPlanRDDBackend {
    friend struct catalyst::NodeFactory<NativeSparkPlanRDDBackend>;
    using Services = catalyst::QualifiedNative<NativePlanningServicesAttachment>;
    using RangeBindings = std::vector<cppgc::Member<const NativeRangeShuffleBinding>>;
    using SubqueryResults = std::vector<std::pair<cppgc::Member<const execution::CollectedSubqueryExec>,
        cppgc::Member<const execution::CollectedSubqueryResult>>>;
    using GCArgs = std::tuple<Services, cppgc::Member<const NativePartitionCoalescer>, RangeBindings, SubqueryResults>;
    struct Prepared { GCArgs args; };
    static Prepared prepare(execution::PlanningOwnerAccess &, NativePlanningServicesAttachment,
        execution::PlanningBorrow<const NativePartitionCoalescer> = {});
public:
    NativeSparkPlanRDDBackend(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *) const override;
    std::shared_ptr<SparkContext> spark_context() const override { return context(); }
    BatchRDDPtr completed_result_rdd(execution::SparkPlan::Ptr, execution::CollectedPlanResult::Ptr, int32_t) const override;
    void install_range_shuffle(NativeRangeShuffleBinding::Ptr) const;
    void prepare_subquery(execution::PlanningBorrow<const execution::CollectedSubqueryExec>) const override;
    execution::CollectedSubqueryResult::Ptr collect_subquery_ready(
        execution::PlanningBorrow<const execution::CollectedSubqueryExec>) const override;
    bool subquery_ready(execution::PlanningBorrow<const execution::CollectedSubqueryExec>) const;
    void install_subquery_result(execution::PlanningBorrow<const execution::CollectedSubqueryExec>,
        execution::CollectedSubqueryResult::Ptr) const;
    NativeRangeShuffleBinding::Ptr range_shuffle(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeExec>) const;
    BatchRDDPtr coalesce(execution::PlanningBorrow<const execution::CoalesceExec>, BatchRDDPtr) const override;
    BatchRDDPtr union_all(execution::PlanningBorrow<const execution::UnionExec>, std::vector<BatchRDDPtr>) const override;
    BatchRDDPtr range(execution::PlanningBorrow<const execution::RangeExec>) const override;
    BatchRDDPtr one_row(execution::PlanningBorrow<const execution::RDDScanExec>) const override;
    BatchRDDPtr rdd_scan(execution::PlanningBorrow<const execution::RDDScanExec>) const override;
    BatchRDDPtr empty_relation(execution::PlanningBorrow<const execution::EmptyRelationExec>) const override;
    BatchRDDPtr local_table_scan(execution::PlanningBorrow<const execution::LocalTableScanExec>) const override;
    execution::CollectedPlanResult::Ptr local_table_result(
        execution::PlanningBorrow<const execution::LocalTableScanExec>) const override;
    BatchRDDPtr data_source(execution::PlanningBorrow<const execution::datasources::v2::BatchScanExec>) const override;
    BatchRDDPtr cached_data_source(execution::PlanningBorrow<const execution::columnar::InMemoryTableScanExec>,
        StorageSchema, uint64_t generation, uint32_t partitions) const;
    BatchRDDPtr replicate_rows(execution::PlanningBorrow<const execution::ReplicateRowsExec>, BatchRDDPtr) const override;
    BatchRDDPtr generate(execution::PlanningBorrow<const execution::GenerateExec>, BatchRDDPtr) const override;
    BatchRDDPtr expand(execution::PlanningBorrow<const execution::ExpandExec>, BatchRDDPtr) const override;
    BatchRDDPtr merge_rows(execution::PlanningBorrow<const execution::datasources::v2::MergeRowsExec>, BatchRDDPtr) const override;
    execution::AggregatingAccumulator::NativePtr aggregating_accumulator(execution::PlanningBorrow<const execution::CollectMetricsExec>) const override;
    BatchRDDPtr collect_metrics(execution::PlanningBorrow<const execution::CollectMetricsExec>, BatchRDDPtr, execution::AggregatingAccumulator::NativePtr) const override;
    BatchRDDPtr project(execution::PlanningBorrow<const execution::ProjectExec>, BatchRDDPtr) const override;
    BatchRDDPtr eval_native_scalar(execution::PlanningBorrow<const execution::native_scalar::NativeScalarEvalExec>, BatchRDDPtr) const override;
    BatchRDDPtr filter(execution::PlanningBorrow<const execution::FilterExec>, BatchRDDPtr) const override;
    BatchRDDPtr window_group_limit(execution::PlanningBorrow<const execution::window::WindowGroupLimitExec>, BatchRDDPtr) const override;
    BatchRDDPtr window(execution::PlanningBorrow<const execution::window::WindowExec>, BatchRDDPtr) const override;
    BatchRDDPtr hash_aggregate(execution::PlanningBorrow<const execution::aggregate::HashAggregateExec>, BatchRDDPtr) const override;
    BatchRDDPtr sample(execution::PlanningBorrow<const execution::SampleExec>, BatchRDDPtr) const override;
    BatchRDDPtr sort_aggregate(execution::PlanningBorrow<const execution::aggregate::SortAggregateExec>, BatchRDDPtr) const override;
    BatchRDDPtr limit(execution::PlanningBorrow<const execution::BaseLimitExec>, BatchRDDPtr) const override;
    BatchRDDPtr sort(execution::PlanningBorrow<const execution::SortExec>, BatchRDDPtr) const override;
    BatchRDDPtr collect_tail(execution::PlanningBorrow<const execution::CollectTailExec>, BatchRDDPtr) const override;
    BatchRDDPtr collect_limit(execution::PlanningBorrow<const execution::CollectLimitExec>, BatchRDDPtr) const override;
    BatchRDDPtr take_ordered(execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec>, BatchRDDPtr) const override;
    BatchRDDPtr shuffle_exchange(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeExec>, BatchRDDPtr) const override;
    std::any broadcast_exchange(execution::PlanningBorrow<const execution::exchange::BroadcastExchangeExec>, BatchRDDPtr) const override;
    execution::SparkPlan::Ptr full_outer_broadcast_plan(execution::PlanningBorrow<const execution::joins::BroadcastNestedLoopJoinExec>) const override;
    BatchRDDPtr full_outer_stage(execution::PlanningBorrow<const execution::joins::FullOuterStageExec>, BatchRDDPtr) const override;
    BatchRDDPtr broadcast_nested_loop_join(execution::PlanningBorrow<const execution::joins::BroadcastNestedLoopJoinExec>, BatchRDDPtr, const std::any &) const override;
    BatchRDDPtr broadcast_hash_join(execution::PlanningBorrow<const execution::joins::BroadcastHashJoinExec>, BatchRDDPtr, const std::any &) const override;
    BatchRDDPtr cartesian_product(execution::PlanningBorrow<const execution::joins::CartesianProductExec>, BatchRDDPtr, BatchRDDPtr) const override;
    BatchRDDPtr sort_merge_join(execution::PlanningBorrow<const execution::joins::SortMergeJoinExec>, BatchRDDPtr, BatchRDDPtr) const override;
    BatchRDDPtr shuffled_hash_join(execution::PlanningBorrow<const execution::joins::ShuffledHashJoinExec>, BatchRDDPtr, BatchRDDPtr) const override;
private:
    BatchRDDPtr finish_broadcast_join(const execution::SparkPlan::Ptr &, NativeBatchPlanningRDD::Ptr,
        execution::PlanningBorrow<const execution::exchange::BroadcastExchangeExec>, const std::any &) const;
    BatchRDDPtr narrow(const execution::SparkPlan::Ptr &, BatchRDDPtr, NativeSortBinding::Ptr = {}, NativeLimitBinding::Ptr = {}) const;
    const NativePlanningServicesAttachment &services_attachment() const { return fields_.get<0>().get(); }
    const std::shared_ptr<const NativeRDDPlanningServices> &services() const { return fields_.get<0>().get().get(); }
    const std::shared_ptr<SparkContext> &context() const { return fields_.get<0>().get().context(); }
    execution::PlanningBorrow<const NativePartitionCoalescer> coalescer() const {
        return execution::CurrentAccess::get().local(fields_.get<1>());
    }
    mutable catalyst::PlanningFields<Services, cppgc::Member<const NativePartitionCoalescer>, RangeBindings, SubqueryResults> fields_;
};
} // namespace lemo
