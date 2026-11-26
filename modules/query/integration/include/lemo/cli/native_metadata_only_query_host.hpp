// Native local partition-metadata adapter for Spark 4.0.1 OptimizeMetadataOnlyQuery.
// Apache-2.0. This provider is assembled by the entry/Session owner.
#pragma once
#include "lemo/execution/optimize_metadata_only_query.hpp"
#include "lemo/native_planning/planning_connection.hpp"

namespace lemo {

class NativeMetadataOnlyQueryHost final : public execution::MetadataOnlyQueryHost {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs {
        Fields fields;
    };
    friend struct catalyst::NodeFactory<NativeMetadataOnlyQueryHost>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, NativePlanningConnection connection) {
        return {Fields({catalyst::qualify_native(std::move(connection))})};
    }
public:
    NativeMetadataOnlyQueryHost(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : MetadataOnlyQueryHost(access), fields_(std::move(args.fields)) {}
    bool supports_aggregate(const catalyst::AggregateFunction &) const override;
    execution::PlanningBorrow<const catalyst::LocalRelationData> from_partition_values(
        const Attributes &, const Values &) const override;
    execution::PlanningBorrow<const catalyst::LocalRelationData> from_catalog_partitions(
        const Attributes &, const std::vector<catalyst::CatalogTablePartition> &,
        const std::string &time_zone) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        MetadataOnlyQueryHost::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    const NativePlanningConnection &connection() const { return fields_.get<0>().get(); }
    Fields fields_;
};

} // namespace lemo
