// Apache Spark 4.0.1 LogicalRelation.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/base_relation.hpp"
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/plans/logical/stream_source_aware_logical_plan.hpp"
namespace lemo::execution::datasources {
class LogicalRelation final : public catalyst::ExposesMetadataColumns<catalyst::LeafNode>,
        public catalyst::MultiInstanceRelation, public catalyst::StreamSourceAwareLogicalPlan {
    using Base = catalyst::ExposesMetadataColumns<catalyst::LeafNode>;
    using StoredOutput = typename catalyst::FieldCodec<Attributes>::Stored;
    using StoredTable = std::optional<catalyst::QualifiedNative<catalyst::CatalogTable>>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const sql::sources::BaseRelation>,StoredOutput,
        StoredTable,bool,cppgc::Member<const catalyst::SparkDataStream>,std::optional<StoredOutput>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct catalyst::NodeFactory<LogicalRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, sql::sources::BaseRelation::Ptr, Attributes,
        std::optional<catalyst::CatalogTable> = {}, bool is_streaming = false,
        PlanningBorrow<const catalyst::SparkDataStream> = {});
public:
    using Ptr = PlanningBorrow<const LogicalRelation>;
    LogicalRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    static Ptr from_relation(PlanningOwnerAccess &,sql::sources::BaseRelation::Ptr,bool is_streaming = false);
    static Ptr from_relation(PlanningOwnerAccess &,sql::sources::BaseRelation::Ptr,catalyst::CatalogTable);
    sql::sources::BaseRelation::Ptr relation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Attributes output() const override;
    std::optional<catalyst::CatalogTable> catalog_table() const;
    bool is_streaming() const override { return fields_.get<3>(); }
    catalyst::AttributeMap<PlanningBorrow<const catalyst::AttributeReference>> attribute_map() const;
    Ptr with_relation(sql::sources::BaseRelation::Ptr,Attributes) const;
    catalyst::LogicalPlan::Ptr with_stream(PlanningBorrow<const catalyst::SparkDataStream>) const override;
    PlanningBorrow<const catalyst::SparkDataStream> get_stream() const override { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
    catalyst::LogicalPlan::Ptr new_instance() const override;
    catalyst::Statistics compute_stats(const catalyst::StatisticsOptions &) const override;
    void refresh() const override;
    Attributes metadata_output() const override;
    catalyst::LogicalPlan::Ptr with_metadata_columns() const override;
    std::string node_name() const override { return "LogicalRelation"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(output().size()); }
    JsonFields json_fields() const override { return {{"isStreaming",is_streaming() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attrs = output(); return {attrs.begin(),attrs.end()}; }
    catalyst::LogicalPlan::Ptr copy_with_children(Children) const override;
    catalyst::LogicalPlan::Ptr copy_with_expressions(Expressions) const override;
    catalyst::LogicalPlan::Ptr do_canonicalize() const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    mutable Fields fields_;
};
struct LogicalRelationWithTable {
    using Match = std::pair<sql::sources::BaseRelation::Ptr,std::optional<catalyst::CatalogTable>>;
    static std::optional<Match> unapply(catalyst::LogicalPlan::Ptr plan);
};
}
