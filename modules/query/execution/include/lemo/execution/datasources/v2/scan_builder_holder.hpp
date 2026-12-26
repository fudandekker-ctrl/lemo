// Spark 4.0.1 V2ScanRelationPushDown.scala ScanBuilderHolder; fixed 29434ea, Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/connector/read/scan_builder.hpp"
#include "lemo/catalyst/connector/expressions/aggregate/aggregation.hpp"
namespace lemo::execution::datasources::v2 {
// Query-local intermediate LP, consumed entirely within the seven source
// passes. This is mutable builder state, not a published executable scan.
class ScanBuilderHolder final : public catalyst::LeafNode {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredMap = catalyst::AttributeMapStored<catalyst::Expression::Ptr>;
    struct GCArgs {
        PreparedOrigin origin;
        catalyst::LeafLike<catalyst::LogicalPlan>::PreparedChildren children;
        StoredOutput output;
        cppgc::Member<const catalyst::DataSourceRelation> relation;
        cppgc::Member<const catalyst::ScanBuilder> builder;
    };
    friend struct catalyst::NodeFactory<ScanBuilderHolder>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes,
        PlanningBorrow<const catalyst::DataSourceRelation>, PlanningBorrow<const catalyst::ScanBuilder>);
public:
    using HolderPtr = PlanningBorrow<const ScanBuilderHolder>;
    ScanBuilderHolder(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), output_(std::move(args.output)),
          relation_(args.relation), builder_(args.builder) {}
    Attributes output() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, output_); }
    PlanningBorrow<const catalyst::DataSourceRelation> relation() const { return catalyst::CurrentAccess::get().local(relation_); }
    PlanningBorrow<const catalyst::ScanBuilder> builder() const { return catalyst::CurrentAccess::get().local(builder_); }
    catalyst::connector::aggregate::Aggregation::Ptr pushed_aggregate() const { return catalyst::CurrentAccess::get().local(aggregate_); }
    catalyst::AttributeMap<catalyst::Expression::Ptr> pushed_aggregate_output_map() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredMap>::read(access, aggregate_map_);
    }
    void set_output(Attributes) const;
    void set_aggregate(catalyst::connector::aggregate::Aggregation::Ptr, Attributes,
        const catalyst::AttributeMap<catalyst::Expression::Ptr> &) const;
    std::string node_name() const override { return "ScanBuilderHolder"; }
    std::string arg_string(int32_t) const override { return relation()->name(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *) const override;
protected:
    Expressions expression_arguments() const override { const auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    mutable StoredOutput output_;
    cppgc::Member<const catalyst::DataSourceRelation> relation_;
    cppgc::Member<const catalyst::ScanBuilder> builder_;
    mutable cppgc::Member<const catalyst::connector::aggregate::Aggregation> aggregate_;
    mutable StoredMap aggregate_map_;
};
} // namespace lemo::execution::datasources::v2
