// Apache Spark 4.0.1 InMemoryTableScanExec.scala; Apache-2.0.
#pragma once
#include "lemo/execution/columnar/in_memory_relation.hpp"
namespace lemo::execution::columnar {
class InMemoryTableScanLike : public LeafExecNode {
public:
    virtual bool is_materialized() const=0;
    virtual PlanningRDD::Ptr base_cache_rdd() const=0;
    virtual catalyst::Statistics runtime_statistics() const=0;
protected:
    InMemoryTableScanLike(PlanningOwnerAccess &access,GCBase &&base) noexcept
        : LeafExecNode(access,std::move(base)) {}
};
class InMemoryTableScanExec final : public InMemoryTableScanLike {
    using StoredAttributes=std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredExpressions=std::vector<cppgc::Member<const catalyst::Expression>>;
    using Fields=catalyst::PlanningFields<StoredAttributes,StoredExpressions,cppgc::Member<const InMemoryRelation>,
        cppgc::Member<const QueryExecutionSession>,bool,bool>;
    struct GCArgs {GCBase base;Fields fields;};
    friend struct catalyst::NodeFactory<InMemoryTableScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &,Attributes,Expressions,InMemoryRelation::Ptr,QueryExecutionSession::Ptr={});
public:
    using Ptr=PlanningBorrow<const InMemoryTableScanExec>;
    InMemoryTableScanExec(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : InMemoryTableScanLike(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    Attributes output() const override {auto a=catalyst::CurrentAccess::get();return catalyst::FieldRead<StoredAttributes>::read(a,fields_.get<0>());}
    Expressions predicates() const {auto a=catalyst::CurrentAccess::get();return catalyst::FieldRead<StoredExpressions>::read(a,fields_.get<1>());}
    InMemoryRelation::Ptr relation() const {return catalyst::CurrentAccess::get().local(fields_.get<2>());}
    QueryExecutionSession::Ptr session() const {return catalyst::CurrentAccess::get().local(fields_.get<3>());}
    bool supports_row_based() const override {return true;}
    bool supports_columnar() const override {return fields_.get<4>();}
    bool partition_pruning_enabled() const {return fields_.get<5>();}
    std::optional<std::vector<std::string>> vector_types() const override;
    catalyst::PartitioningPtr output_partitioning() const override;
    catalyst::SortOrder::Ordering output_ordering() const override;
    metric::SQLMetricMap metrics() const override {return scan_counters().metrics();}
    bool is_materialized() const override {return relation()->cache_builder()->is_cached_column_buffers_loaded();}
    PlanningRDD::Ptr base_cache_rdd() const override {return relation()->cache_builder()->cached_column_buffers();}
    catalyst::Statistics runtime_statistics() const override;
    int64_t read_partitions() const {return scan_counters().read_partitions();}
    int64_t read_batches() const {return scan_counters().read_batches();}
    std::vector<AnyPtr> inner_children() const override {return {relation()};}
    std::string node_name() const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override {return arg_string(25);}
    JsonFields json_fields() const override {return {};}
    void Trace(cppgc::Visitor *v) const override {InMemoryTableScanLike::Trace(v);fields_.Trace(v);}
protected:
    Expressions expression_arguments() const override;
    SparkPlan::Ptr copy_with_expressions(Expressions) const override;
    SparkPlan::Ptr copy_with_children(Children) const override;
    SparkPlan::Ptr do_canonicalize() const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
private:
    SparkPlan::Ptr cached_plan() const;
    catalyst::Expression::Ptr update_attribute(catalyst::Expression::Ptr) const;
    PlanningRDD::Ptr filtered_cached_batches() const;
    const CacheScanCounters &scan_counters() const;
    Fields fields_;
    mutable std::optional<catalyst::QualifiedNative<CacheScanCounters>> counters_;
    mutable std::recursive_mutex counters_mutex_;
};
}
