// Spark 4.0.1 ColumnStats.scala:24–41; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::execution::columnar {
// Schema ASTs only; gathering per-row statistics remains in the native engine.
class ColumnStatisticsSchema final : public PlanningHeapObject {
    using Stored = std::vector<cppgc::Member<const catalyst::AttributeReference>>;
    struct GCArgs { std::tuple<Stored> fields; }; friend struct catalyst::NodeFactory<ColumnStatisticsSchema>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::AttributePtr attribute) {
        if (!attribute) throw std::invalid_argument("missing cache statistics attribute");
        Stored values;
        const auto add = [&](const std::string &suffix, const duckdb::LogicalType &type, bool nullable, catalyst::TypeAnnotationsPtr annotations = {}) {
            values.push_back(access.member(catalyst::NodeFactory<catalyst::AttributeReference>::make(access, attribute->name() + suffix, type, nullable, catalyst::Metadata{}, catalyst::ExprId::new_expr_id(), std::vector<std::string>{}, annotations)));
        };
        // Source declaration allocates upper before lower; schema lists lower first.
        add(".upperBound", attribute->data_type(), true, attribute->type_annotations());
        add(".lowerBound", attribute->data_type(), true, attribute->type_annotations());
        add(".nullCount", duckdb::LogicalType::INTEGER, false);
        add(".count", duckdb::LogicalType::INTEGER, false);
        add(".sizeInBytes", duckdb::LogicalType::BIGINT, false);
        return {{std::move(values)}};
    }
public:
    using Ptr = PlanningBorrow<const ColumnStatisticsSchema>;
    ColumnStatisticsSchema(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    auto upper_bound() const { return catalyst::CurrentAccess::get().local(fields_.get<0>().at(0)); }
    auto lower_bound() const { return catalyst::CurrentAccess::get().local(fields_.get<0>().at(1)); }
    auto null_count() const { return catalyst::CurrentAccess::get().local(fields_.get<0>().at(2)); }
    auto count() const { return catalyst::CurrentAccess::get().local(fields_.get<0>().at(3)); }
    auto size_in_bytes() const { return catalyst::CurrentAccess::get().local(fields_.get<0>().at(4)); }
    std::vector<PlanningBorrow<const catalyst::AttributeReference>> schema() const { return {lower_bound(), upper_bound(), null_count(), count(), size_in_bytes()}; }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); fields_.Trace(v); }
private: catalyst::PlanningFields<Stored> fields_;
};
class PartitionStatistics final : public PlanningHeapObject {
    using Lookup = catalyst::AttributeMap<ColumnStatisticsSchema::Ptr>;
    using StoredLookup = typename catalyst::FieldCodec<Lookup>::Stored;
    using Stored = std::vector<cppgc::Member<const catalyst::AttributeReference>>;
    struct GCArgs { std::tuple<StoredLookup, Stored> fields; }; friend struct catalyst::NodeFactory<PartitionStatistics>;
    static GCArgs prepare(PlanningOwnerAccess &access, const catalyst::LogicalPlan::Attributes &attributes) {
        typename Lookup::Entries entries; Stored schema;
        for (auto attribute : attributes) {
            const auto statistics = catalyst::NodeFactory<ColumnStatisticsSchema>::make(access, attribute);
            entries.emplace_back(attribute, statistics);
            for (auto column : statistics->schema()) schema.push_back(access.member(column));
        }
        return {{catalyst::FieldCodec<Lookup>::store(access, Lookup(std::move(entries))), std::move(schema)}};
    }
public:
    using Ptr = PlanningBorrow<const PartitionStatistics>;
    PartitionStatistics(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    Lookup for_attribute() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredLookup>::read(access, fields_.get<0>()); }
    auto schema() const { return member_view(fields_.get<1>()); }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); fields_.Trace(v); }
private: catalyst::PlanningFields<StoredLookup, Stored> fields_;
};
} // namespace lemo::execution::columnar
