#pragma once
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/plan/source_partitions.hpp"

namespace lemo {
// The only constructor takes the pure value catalog. Its internal control block
// is minted here; no caller shared owner/deleter can become a hidden graph edge.
class NativeFixedCatalogValue final {
public:
    explicit NativeFixedCatalogValue(TableCatalog catalog)
        : catalog_(std::make_shared<const TableCatalog>(std::move(catalog))) {}
    const TableCatalog &get() const { return *catalog_; }
private:
    std::shared_ptr<const TableCatalog> catalog_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<::lemo::NativeFixedCatalogValue> {
    static ::lemo::NativeFixedCatalogValue prepare(::lemo::NativeFixedCatalogValue value) { return value; }
    static void validate(const ::lemo::NativeFixedCatalogValue &) {}
};
// These exact descriptors contain only native strings, integers, optionals and
// vectors. Qualification does not add a second source-domain validation policy.
template<> struct NativeQualification<std::vector<physical::SourceRange>> {
    static std::vector<physical::SourceRange> prepare(std::vector<physical::SourceRange> value) { return value; }
    static void validate(const std::vector<physical::SourceRange> &) {}
};
template<> struct NativeQualification<physical::PhysicalSourcePartition> {
    static physical::PhysicalSourcePartition prepare(physical::PhysicalSourcePartition value) { return value; }
    static void validate(const physical::PhysicalSourcePartition &) {}
};
}
namespace lemo {
using NativeFixedSplitProvider = catalyst::PlanningClosure<std::vector<physical::PhysicalSourcePartition>(physical::SourcePartitionDomain)>;
// Immutable planning facts. SourceId/ValueId and executable readers remain with
// the later lowerer. Only the same actual input is referenced by scan/partitions.
class NativeFixedInput final : public execution::PlanningHeapObject {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativeFixedCatalogValue>, std::string,
        catalyst::QualifiedNative<std::vector<physical::SourceRange>>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeFixedInput>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, NativeFixedCatalogValue, std::string);
public:
    NativeFixedInput(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    const std::string &table_name() const { return fields_.get<1>(); }
    const TableCatalog &catalog() const { return fields_.get<0>().get().get(); }
    const TableDefinition &definition() const { return catalog().at(table_name()); }
    const std::vector<physical::SourceRange> &ranges() const { return fields_.get<2>().get(); }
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
void validate_native_fixed_scan(const catalyst::Scan &, const BoundRelation &);
// Complete domain validation precedes publication of any partition; successful
// lazy partition caching remains owned by BatchScanExec.
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(catalyst::PlanningOwnerAccess &, TableCatalog,
    NativeFixedSplitProvider, bool share_fixed_scans = false);
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(catalyst::PlanningOwnerAccess &, TableCatalog);
} // namespace lemo
