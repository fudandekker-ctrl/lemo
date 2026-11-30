// Spark 4.0.1 catalog/interface.scala:1079-1153, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
namespace lemo::catalyst {
template<> struct NativeQualification<CatalogTablePartition> {
    static CatalogTablePartition prepare(CatalogTablePartition value) { return value; }
    static void validate(const CatalogTablePartition &) noexcept {}
};
template<> struct FieldCodec<CatalogTablePartition> {
    using Stored = QualifiedNative<CatalogTablePartition>;
    static Stored store(PlanningOwnerAccess &, CatalogTablePartition value) { return qualify_native(std::move(value)); }
};
template<> struct FieldRead<QualifiedNative<CatalogTablePartition>> {
    using Local = CatalogTablePartition;
    static Local read(PlanningOwnerAccess &,const QualifiedNative<CatalogTablePartition> &value) { return value.get(); }
};
class HiveTableRelation final : public LeafNode, public MultiInstanceRelation {
    using StoredAttributes = typename FieldCodec<Attributes>::Stored;
    using StoredStats = typename FieldCodec<std::optional<Statistics>>::Stored;
    using Partitions = std::optional<std::vector<CatalogTablePartition>>;
    using StoredPartitions = typename FieldCodec<Partitions>::Stored;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        std::tuple<QualifiedNative<CatalogTable>,StoredAttributes, StoredAttributes, StoredStats, StoredPartitions> fields; };
    friend struct NodeFactory<HiveTableRelation>;
    static GCArgs prepare(PlanningOwnerAccess &,CatalogTable, Attributes, Attributes, std::optional<Statistics> = {}, Partitions = {});
public:
    HiveTableRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const CatalogTable &table_meta() const { return fields_.get<0>().get(); }
    Attributes data_cols() const {
        auto access = CurrentAccess::get();
        return FieldRead<StoredAttributes>::read(access, fields_.get<1>());
    }
    Attributes partition_cols() const {
        auto access = CurrentAccess::get();
        return FieldRead<StoredAttributes>::read(access, fields_.get<2>());
    }
    std::optional<Statistics> table_stats() const {
        auto access = CurrentAccess::get();
        return FieldRead<StoredStats>::read(access, fields_.get<3>());
    }
    Partitions pruned_partitions() const {
        auto access = CurrentAccess::get();
        return FieldRead<StoredPartitions>::read(access, fields_.get<4>());
    }
    Attributes output() const override;
    bool is_partitioned() const { return !partition_cols().empty(); }
    Statistics compute_stats(const StatisticsOptions &) const override;
    LogicalPlan::Ptr new_instance() const override;
    std::string node_name() const override { return "HiveTableRelation"; }
    std::string simple_string(int32_t maximum) const override;
    std::string arg_string(int32_t maximum) const override;
    std::string code_arguments() const override { return table_meta().identifier.to_string(); }
    JsonFields json_fields() const override { return {{"table",table_meta().identifier.to_string()}}; }
    void Trace(cppgc::Visitor *visitor) const override {
        LeafNode::Trace(visitor);
        fields_.Trace(visitor);
    }
protected:
    Expressions expression_arguments() const override {
        auto values = output();
        return {values.begin(), values.end()};
    }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr do_canonicalize() const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<QualifiedNative<CatalogTable>,StoredAttributes, StoredAttributes, StoredStats, StoredPartitions> fields_;
};
}
