// Apache Spark 4.0.1 CollectMetricsExec.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/aggregating_accumulator.hpp"
namespace lemo::execution {
class CollectMetricsExec final : public UnaryExecNode {
public:
    using Metrics = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
private:
    using StoredMetrics = catalyst::FieldCodec<Metrics>::Stored;
    struct GCArgs { GCBase base; std::tuple<std::string, StoredMetrics> fields; };
    friend struct catalyst::NodeFactory<CollectMetricsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, Metrics, SparkPlan::Ptr);
public:
    CollectMetricsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    Metrics metric_expressions() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredMetrics>::read(access, fields_.get<1>());
    }
    Attributes metrics_schema() const;
    AggregatingAccumulator::NativePtr accumulator() const;
    // Native compilation/lineage adaptation only. The replacement child must
    // retain the exact output binding; the user observation remains this same
    // source accumulator. Ordinary Spark copies keep their fresh lazy state.
    PlanningBorrow<const CollectMetricsExec> with_native_input(SparkPlan::Ptr) const;
    int64_t accumulator_id() const { return accumulator()->id(); }
    AggregatingAccumulator::Row collected_metrics() const { return accumulator()->value(); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    void reset_metrics() const override;
    std::string node_name() const override { return "CollectMetrics"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    using CollectedMetrics = std::map<std::string, AggregatingAccumulator::Row>;
    static CollectedMetrics collect(SparkPlan::Ptr);
    void Trace(cppgc::Visitor *v) const override { UnaryExecNode::Trace(v); fields_.Trace(v); v->Trace(native_observation_); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<std::string, StoredMetrics> fields_;
    mutable std::optional<catalyst::QualifiedNative<AggregatingAccumulatorLease>> accumulator_;
    // Managed view-to-source edge only; no planning graph enters native kernels
    // or the accumulator lease delivered to Task completion.
    mutable cppgc::Member<const CollectMetricsExec> native_observation_;
};
} // namespace lemo::execution
