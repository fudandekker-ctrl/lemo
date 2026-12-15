// Apache Spark 4.0.1 InMemoryRelation.scala; 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/columnar/cached_batch_serializer.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/columnar/partition_statistics_description.hpp"
namespace lemo::execution::columnar {
class CachedRDDBuilder final : public PlanningHeapObject {
    using Fields=catalyst::PlanningFields<cppgc::Member<const CachedBatchSerializer>,int32_t,int32_t,
        cppgc::Member<const SparkPlan>,std::optional<std::string>,cppgc::Member<const catalyst::LogicalPlan>,
        cppgc::Member<const QueryExecutionSession>,cppgc::Member<const CacheRuntime>,bool,std::string,
        catalyst::QualifiedNative<CacheStatisticsCounters>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<CachedRDDBuilder>;
    static GCArgs prepare(PlanningOwnerAccess &,CachedBatchSerializer::Ptr,storage::StorageLevel::Ptr,
        SparkPlan::Ptr,std::optional<std::string>,catalyst::LogicalPlan::Ptr,QueryExecutionSession::Ptr);
public:
    using Ptr=PlanningBorrow<const CachedRDDBuilder>;
    CachedRDDBuilder(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    CachedBatchSerializer::Ptr serializer() const {return catalyst::CurrentAccess::get().local(fields_.get<0>());}
    storage::StorageLevel::Ptr storage_level() const {return storage::StorageLevel::from_flags(fields_.get<1>(),fields_.get<2>());}
    SparkPlan::Ptr cached_plan() const {return catalyst::CurrentAccess::get().local(fields_.get<3>());}
    const std::optional<std::string> &table_name() const {return fields_.get<4>();}
    catalyst::LogicalPlan::Ptr logical_plan() const {return catalyst::CurrentAccess::get().local(fields_.get<5>());}
    QueryExecutionSession::Ptr session() const {return catalyst::CurrentAccess::get().local(fields_.get<6>());}
    CacheRuntime::Ptr runtime() const {return catalyst::CurrentAccess::get().local(fields_.get<7>());}
    bool supports_columnar_input() const {return fields_.get<8>();}
    const std::string &cached_name() const {return fields_.get<9>();}
    const CacheStatisticsCounters &statistics_counters() const {return fields_.get<10>().get();}
    PlanningRDD::Ptr cached_column_buffers() const;
    void clear_cache(bool blocking=false) const;
    bool is_cached_column_buffers_loaded() const;
    bool uses_disk_fill() const;
    std::optional<CacheRuntime::DiskStatistics> disk_cache_statistics() const;
    Ptr with_cached_plan(SparkPlan::Ptr) const;
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);v->Trace(buffers_);}
private:
    PlanningRDD::Ptr build_buffers() const;
    Fields fields_;
    mutable cppgc::Member<const PlanningRDD> buffers_;
    mutable bool buffers_are_loaded_=false;
    mutable std::recursive_mutex mutex_;
};
class InMemoryRelation final : public catalyst::LeafNode,public catalyst::MultiInstanceRelation {
    using StoredAttributes=std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredOrdering=std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Fields=catalyst::PlanningFields<StoredAttributes,cppgc::Member<const CachedRDDBuilder>,StoredOrdering,cppgc::Member<const PartitionStatistics>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;Fields fields;std::optional<catalyst::StatisticsStored> stats;};
    friend struct catalyst::NodeFactory<InMemoryRelation>;
    static GCArgs prepare(PlanningOwnerAccess &,Attributes,CachedRDDBuilder::Ptr,catalyst::SortOrder::Ordering,std::optional<catalyst::Statistics> = {});
public:
    using Ptr=PlanningBorrow<const InMemoryRelation>;
    InMemoryRelation(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)),stats_(std::move(args.stats)) {}
    static SparkPlan::Ptr convert_to_columnar_if_possible(SparkPlan::Ptr);
    static Ptr create(PlanningOwnerAccess &,storage::StorageLevel::Ptr,PlanningBorrow<const QueryExecution>,std::optional<std::string> = {});
    static Ptr create(PlanningOwnerAccess &,CachedRDDBuilder::Ptr,PlanningBorrow<const QueryExecution>);
    static Ptr create(PlanningOwnerAccess &,CachedBatchSerializer::Ptr,storage::StorageLevel::Ptr,SparkPlan::Ptr,
        std::optional<std::string>,catalyst::LogicalPlan::Ptr,QueryExecutionSession::Ptr);
    Attributes output() const override {auto access=catalyst::CurrentAccess::get();return catalyst::FieldRead<StoredAttributes>::read(access,fields_.get<0>());}
    CachedRDDBuilder::Ptr cache_builder() const {return catalyst::CurrentAccess::get().local(fields_.get<1>());}
    SparkPlan::Ptr cached_plan() const {return cache_builder()->cached_plan();}
    PartitionStatistics::Ptr partition_statistics() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    catalyst::SortOrder::Ordering output_ordering() const override {auto access=catalyst::CurrentAccess::get();return catalyst::FieldRead<StoredOrdering>::read(access,fields_.get<2>());}
    std::vector<AnyPtr> inner_children() const override {return {cached_plan()};}
    catalyst::Statistics stats_of_plan_to_cache() const;
    void update_stats(int64_t,catalyst::AttributeMap<catalyst::ColumnStat>) const;
    // Read the saved estimate, overlaid with complete materialization facts.
    // No estimation configuration or native computation admission is required.
    catalyst::Statistics compute_stats() const;
    catalyst::Statistics compute_stats(const catalyst::StatisticsOptions &) const override;
    Ptr with_output(Attributes) const;
    catalyst::LogicalPlan::Ptr new_instance() const override;
    catalyst::LogicalPlan::Ptr clone() const override { return with_output(output()); }
    std::string node_name() const override {return "InMemoryRelation";}
    std::string simple_string(int32_t = 25) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);MultiInstanceRelation::Trace(v);fields_.Trace(v);if(stats_)stats_->Trace(v);}
protected:
    Expressions expression_arguments() const override;
    catalyst::LogicalPlan::Ptr copy_with_expressions(Expressions) const override;
    catalyst::LogicalPlan::Ptr copy_with_children(Children) const override;
    catalyst::LogicalPlan::Ptr do_canonicalize() const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    Fields fields_;
    std::optional<catalyst::Statistics> optional_plan_statistics() const;
    mutable std::optional<catalyst::StatisticsStored> stats_;
    mutable std::recursive_mutex stats_mutex_;
};
}
