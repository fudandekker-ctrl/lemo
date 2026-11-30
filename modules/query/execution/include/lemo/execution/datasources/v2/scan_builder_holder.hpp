// Spark 4.0.1 V2ScanRelationPushDown.scala ScanBuilderHolder; fixed 29434ea, Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/connector/read/scan_builder.hpp"
#include "lemo/catalyst/connector/read/push_down_interfaces.hpp"
#include "lemo/execution/datasources/v2/pushed_down_operators.hpp"
namespace lemo::execution::datasources::v2 {
// Query-local intermediate LP, consumed entirely within the seven source
// passes. This is mutable builder state, not a published executable scan.
class ScanBuilderHolder final : public catalyst::LeafNode {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::connector::SortOrder>>;
    using StoredPredicates = std::vector<cppgc::Member<const catalyst::connector::filter::Predicate>>;
    using StoredMap = catalyst::AttributeMapStored<catalyst::Expression::Ptr>;
    struct GCArgs {
        PreparedOrigin origin;
        catalyst::LeafLike<catalyst::LogicalPlan>::PreparedChildren children;
        StoredOutput output;
        cppgc::Member<const catalyst::DataSourceV2Relation> relation;
        cppgc::Member<const catalyst::ScanBuilder> builder;
    };
    friend struct catalyst::NodeFactory<ScanBuilderHolder>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes,
        PlanningBorrow<const catalyst::DataSourceV2Relation>, PlanningBorrow<const catalyst::ScanBuilder>);
public:
    using HolderPtr = PlanningBorrow<const ScanBuilderHolder>;
    ScanBuilderHolder(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), output_(std::move(args.output)),
          relation_(args.relation), builder_(args.builder) {}
    Attributes output() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, output_); }
    PlanningBorrow<const catalyst::DataSourceV2Relation> relation() const { return catalyst::CurrentAccess::get().local(relation_); }
    PlanningBorrow<const catalyst::ScanBuilder> builder() const { return catalyst::CurrentAccess::get().local(builder_); }
    catalyst::connector::aggregate::Aggregation::Ptr pushed_aggregate() const { return catalyst::CurrentAccess::get().local(aggregate_); }
    catalyst::AttributeMap<catalyst::Expression::Ptr> pushed_aggregate_output_map() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredMap>::read(access, aggregate_map_);
    }
    void set_aggregate(catalyst::connector::aggregate::Aggregation::Ptr, Attributes,
        const catalyst::AttributeMap<catalyst::Expression::Ptr> &) const;
    void set_predicates(const catalyst::SupportsPushDownV2Filters::Predicates &) const;
    void set_limit(int32_t limit) const { limit_ = limit; }
    void set_offset(int32_t offset) const { offset_ = offset; }
    void set_ordering(const catalyst::SupportsPushDownTopN::Ordering &) const;
    void set_sample(TableSampleInfo sample) const { sample_.emplace(catalyst::qualify_native(sample)); }
    PushedDownOperators::Ptr pushed_down_operators() const;
    std::string node_name() const override { return "ScanBuilderHolder"; }
    std::string arg_string(int32_t) const override { return relation()->name(); }
    std::string code_arguments() const override { return relation()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *) const override;
protected:
    Expressions expression_arguments() const override { const auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    mutable StoredOutput output_;
    cppgc::Member<const catalyst::DataSourceV2Relation> relation_;
    cppgc::Member<const catalyst::ScanBuilder> builder_;
    mutable std::optional<int32_t> limit_, offset_;
    mutable StoredOrdering ordering_;
    mutable std::optional<catalyst::QualifiedNative<TableSampleInfo>> sample_;
    mutable StoredPredicates predicates_;
    mutable cppgc::Member<const catalyst::connector::aggregate::Aggregation> aggregate_;
    mutable StoredMap aggregate_map_;
};
} // namespace lemo::execution::datasources::v2
