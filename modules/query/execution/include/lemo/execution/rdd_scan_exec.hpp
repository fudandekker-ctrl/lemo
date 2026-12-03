// Apache Spark 4.0.1 ExistingRDD.scala:276-327 and SparkStrategies.singleRowRdd.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/execution/stream_source_aware_spark_plan.hpp"
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"

namespace lemo::execution {
class RDDScanExec final : public InputRDDCodegenNode<LeafExecNode>, public StreamSourceAwareSparkPlan {
    using Shape = InputRDDCodegenNode<LeafExecNode>;
    using StoredAttributes = typename catalyst::FieldCodec<Attributes>::Stored;
    using StoredOrdering = typename catalyst::FieldCodec<catalyst::SortOrder::Ordering>::Stored;
    using Fields = catalyst::PlanningFields<StoredAttributes, cppgc::Member<const InternalRowRDDDescription>,
        std::string, cppgc::Member<const catalyst::Partitioning>, StoredOrdering,
        cppgc::Member<const catalyst::SparkDataStream>, bool, cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { GCBase base; Fields fields; std::string display_name; };
    friend struct catalyst::NodeFactory<RDDScanExec>;
    // Preserve the existing OneRowRelation adapter, with an unforgeable private
    // construction path. An arbitrary zero-column RDD is not a singleton.
    static GCArgs prepare(PlanningOwnerAccess &);
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, PlanningBorrow<const InternalRowRDDDescription>,
        std::string, catalyst::PartitioningPtr = {}, catalyst::SortOrder::Ordering = {},
        PlanningBorrow<const catalyst::SparkDataStream> = {});
    static GCArgs prepare_fields(PlanningOwnerAccess &, Attributes, PlanningBorrow<const InternalRowRDDDescription>,
        std::string, catalyst::PartitioningPtr, catalyst::SortOrder::Ordering,
        PlanningBorrow<const catalyst::SparkDataStream>, bool one_row);
public:
    RDDScanExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Attributes output() const override;
    PlanningBorrow<const InternalRowRDDDescription> rdd() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::string &name() const { return fields_.get<2>(); }
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    catalyst::SortOrder::Ordering output_ordering() const override;
    PlanningBorrow<const catalyst::SparkDataStream> get_stream() const override { return catalyst::CurrentAccess::get().local(fields_.get<5>()); }
    bool is_one_row() const { return fields_.get<6>(); }
    PlanningRDD::Ptr input_rdd() const override;
    metric::SQLMetricMap metrics() const override;
    std::string node_name() const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        Shape::Trace(visitor); fields_.Trace(visitor); display_name_.Trace(visitor); metrics_.Trace(visitor); input_rdd_.Trace(visitor);
    }
protected:
    bool create_unsafe_projection() const override { return true; }
    QueryExecutionSession::Ptr copy_context_session() const override { return catalyst::CurrentAccess::get().local(fields_.get<7>()); }
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override { return input_rdd(); }
private:
    const Fields fields_;
    const catalyst::PlanningFields<std::string> display_name_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
    mutable catalyst::PlanningStageState<PlanningRDD> input_rdd_;
};
} // namespace lemo::execution
