#pragma once
#include "lemo/plan/fixed_column_costs.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/fixed_split_provider.hpp"

namespace lemo {
// The only constructor takes the pure value catalog. Its internal control block
// is minted here; no caller shared owner/deleter can become a hidden graph edge.
class NativeFixedCatalogValue final {
public:
    explicit NativeFixedCatalogValue(TableCatalog catalog, FixedCostCatalog costs = {})
        : data_(std::make_shared<const Data>(Data{std::move(catalog), std::move(costs)})) {}
    const TableCatalog &get() const { return data_->catalog; }
    // The same pin supplies table mapping and scan preparation.
    catalyst::LogicalPlan::Ptr build_query(NativePlanningConnection, const native_query_detail::CheckedRead &,
        NativeFixedSplitProvider,
        bool share_fixed_scans, NativeFixedPartitionCatalog) const;
    NativeQueryTable::ReadBuilder read_builder(catalyst::PlanningOwnerAccess &, NativeFixedSplitProvider,
        bool share_fixed_scans, NativeFixedPartitionCatalog) const;
    const FixedColumnCosts *costs(const std::string &name) const {
        const auto it = data_->costs.find(name);
        return it == data_->costs.end() ? nullptr : &it->second;
    }
private:
    struct Data {
        TableCatalog catalog;
        FixedCostCatalog costs;
    };
    std::shared_ptr<const Data> data_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<::lemo::NativeFixedPartitionCatalog> {
    static ::lemo::NativeFixedPartitionCatalog prepare(::lemo::NativeFixedPartitionCatalog value) { return value; }
    static void validate(const ::lemo::NativeFixedPartitionCatalog &) {}
};
template<> struct NativeQualification<::lemo::NativeFixedCatalogValue> {
    static ::lemo::NativeFixedCatalogValue prepare(::lemo::NativeFixedCatalogValue value) { return value; }
    static void validate(const ::lemo::NativeFixedCatalogValue &) {}
};

}
namespace lemo {
// Immutable planning facts. SourceId/ValueId and executable readers remain with
// the later lowerer. Only the same actual input is referenced by scan/partitions.
class NativeFixedInput final : public execution::PlanningHeapObject {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativeFixedCatalogValue>, std::string,
        catalyst::QualifiedNative<std::vector<physical::SourceRange>>, bool>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeFixedInput>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, NativeFixedCatalogValue, std::string,
        const std::set<std::string> &excluded_locations = {});
public:
    NativeFixedInput(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    const std::string &table_name() const { return fields_.get<1>(); }
    const NativeFixedCatalogValue &catalog_value() const { return fields_.get<0>().get(); }
    const TableCatalog &catalog() const { return catalog_value().get(); }
    const TableDefinition &definition() const { return catalog().at(table_name()); }
    const std::vector<physical::SourceRange> &ranges() const { return fields_.get<2>().get(); }
    physical::SourcePartitionDomain read_domain() const { return {ranges(), fields_.get<3>()}; }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    Fields fields_;
};
class NativeFixedInputPartition final : public catalyst::InputPartition {
    using Fields = catalyst::PlanningFields<cppgc::Member<const NativeFixedInput>,
        catalyst::QualifiedNative<physical::PhysicalSourcePartition>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeFixedInputPartition>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, execution::PlanningBorrow<const NativeFixedInput>, physical::PhysicalSourcePartition);
public:
    NativeFixedInputPartition(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputPartition(access), fields_(std::move(args.fields)) {}
    execution::PlanningBorrow<const NativeFixedInput> input() const {
        auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>());
    }
    const physical::PhysicalSourcePartition &partition() const { return fields_.get<1>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    Fields fields_;
};
// Metadata only; no split policy, refresh, reader or Batch consumption.
execution::PlanningBorrow<const NativeFixedInput> validate_native_fixed_scan(
    const catalyst::Scan &, const BoundRelation &);
execution::PlanningBorrow<const NativeFixedInput> native_fixed_read_input(
    const NativeQueryTable &, const catalyst::CaseInsensitiveStringMap &);
// Complete domain validation precedes publication of any partition; successful
// lazy partition caching remains owned by BatchScanExec.
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(catalyst::PlanningOwnerAccess &, TableCatalog,
    NativeFixedSplitProvider, bool share_fixed_scans = false, NativeFixedPartitionCatalog = {}, FixedCostCatalog = {});
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(catalyst::PlanningOwnerAccess &, TableCatalog);

// Bind a group write to the actual native scan constructed for its operation.
// The read callback must describe complete replacement groups from the pinned
// source, and the write callback owns durable publication of those groups.
// If optimization eliminated the target scan, both scan and input are empty.
// The bound source identity is still required to publish remaining output.
using FixedGroupWriteBuilder = catalyst::PlanningClosure<catalyst::connector::WriteBuilder::Ptr(
    const BoundRelation &, catalyst::connector::RowLevelOperation::Command, catalyst::Scan::Ptr,
    execution::PlanningBorrow<const NativeFixedInput>, catalyst::connector::LogicalWriteInfo::Ptr)>;
NativeRowLevelQueryTable::OperationBuilder make_fixed_group_operation_builder(catalyst::PlanningOwnerAccess &,
    NativeQueryTable::ReadBuilder, FixedGroupWriteBuilder);
} // namespace lemo
