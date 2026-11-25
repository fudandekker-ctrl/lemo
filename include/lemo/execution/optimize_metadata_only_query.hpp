// Spark 4.0.1 OptimizeMetadataOnlyQuery.scala; Apache-2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"

namespace lemo::execution {

// Narrow, owner-local directory metadata materialization. It does not execute
// business rows, discover files, encode Task data or replace catalog authority.
class MetadataOnlyQueryHost : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const MetadataOnlyQueryHost>;
    using Attributes = catalyst::LogicalPlan::Attributes;
    using Values = std::vector<std::vector<duckdb::Value>>;
    virtual bool supports_aggregate(const catalyst::AggregateFunction &) const = 0;
    virtual PlanningBorrow<const catalyst::LocalRelationData> from_partition_values(
        const Attributes &, const Values &) const = 0;
    virtual PlanningBorrow<const catalyst::LocalRelationData> from_catalog_partitions(
        const Attributes &, const std::vector<catalyst::CatalogTablePartition> &,
        const std::string &time_zone) const = 0;
protected:
    explicit MetadataOnlyQueryHost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

class OptimizeMetadataOnlyQuery final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs {
        std::string name;
        cppgc::Member<const catalyst::SessionCatalog> catalog;
        cppgc::Member<const MetadataOnlyQueryHost> host;
    };
    friend struct catalyst::NodeFactory<OptimizeMetadataOnlyQuery>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const catalyst::SessionCatalog>,
        MetadataOnlyQueryHost::Ptr = {});
public:
    OptimizeMetadataOnlyQuery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), catalog_(args.catalog), host_(args.host) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        visitor->Trace(catalog_);
        visitor->Trace(host_);
    }
private:
    Ptr replace_table_scan_with_partition_metadata(Ptr child, Ptr relation,
        const catalyst::Expression::Children &) const;
    PlanningBorrow<const catalyst::SessionCatalog> catalog() const {
        return catalyst::CurrentAccess::get().local(catalog_);
    }
    MetadataOnlyQueryHost::Ptr host() const {
        return catalyst::CurrentAccess::get().local(host_);
    }
    cppgc::Member<const catalyst::SessionCatalog> catalog_;
    cppgc::Member<const MetadataOnlyQueryHost> host_;
};

} // namespace lemo::execution
