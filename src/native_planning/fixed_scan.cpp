#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/catalyst/connector/read/supports_report_statistics.hpp"
#include "fixed_source.hpp"
#include <limits>
#include <stdexcept>

namespace cspark {
namespace c = catalyst;
namespace p = physical;
using Access = c::PlanningOwnerAccess;
using Input = execution::PlanningBorrow<const NativeFixedInput>;
using SplitStored = c::FieldCodec<NativeFixedSplitProvider>::Stored;
NativeFixedInput::GCArgs NativeFixedInput::prepare(Access &, NativeFixedCatalogValue fixed, std::string table_name) {
    const auto &definition = fixed.get().at(table_name);
    auto ranges = native_query_detail::fixed_source_ranges(definition, definition.schema);
    return {Fields({c::qualify_native(std::move(fixed)), std::move(table_name), c::qualify_native(std::move(ranges))})};
}
NativeFixedInputPartition::GCArgs NativeFixedInputPartition::prepare(Access &access, Input input,
        p::PhysicalSourcePartition partition) {
    return {Fields({access.member(input), c::qualify_native(std::move(partition))})};
}
class NativeFixedBatch final : public c::Batch {
    using Fields = c::PlanningFields<cppgc::Member<const NativeFixedInput>, SplitStored>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<NativeFixedBatch>;
    static GCArgs prepare(Access &access, Input input, NativeFixedSplitProvider split) {
        return {Fields({access.member(input), c::FieldCodec<NativeFixedSplitProvider>::store(access, std::move(split))})};
    }
public:
    NativeFixedBatch(Access &access, GCArgs &&args) noexcept : Batch(access), fields_(std::move(args.fields)) {}
    Partitions plan_input_partitions() const override {
        auto access = execution::CurrentAccess::get();
        auto input = access.local(fields_.get<0>());
        const p::SourcePartitionDomain domain(input->ranges(), input->definition().empty_source);
        auto split = c::FieldRead<SplitStored>::read(access, fields_.get<1>());
        auto splits = split(domain);
        p::validate_source_domain_partitions(domain, splits);
        Partitions result;
        result.reserve(splits.size());
        for (auto &part : splits)
            result.push_back(c::NodeFactory<NativeFixedInputPartition>::make(access, input, std::move(part)));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    Fields fields_;
};
namespace {
class NativeFixedScan final : public c::Scan, public c::SupportsReportStatistics {
    using Fields = c::PlanningFields<cppgc::Member<const NativeFixedInput>, c::QualifiedNative<c::PlanSchema>, cppgc::Member<const c::Batch>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<NativeFixedScan>;
    static GCArgs prepare(Access &access, Input input, c::PlanSchema schema, NativeFixedSplitProvider split) {
        auto batch = c::NodeFactory<NativeFixedBatch>::make(access, input, std::move(split));
        return {Fields({access.member(input), c::qualify_native(std::move(schema)), access.member(c::Batch::Ptr(batch))})};
    }
public:
    NativeFixedScan(Access &access, GCArgs &&args) noexcept : Scan(access), fields_(std::move(args.fields)) {}
    Input input() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    c::PlanSchema read_schema() const override { return fields_.get<1>().get(); }
    std::string description() const override { return "NativeFixedScan"; }
    c::Batch::Ptr to_batch() const override { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<2>()); }
    c::ScanStatistics estimate_statistics() const override {
        c::ScanStatistics result;
        const auto &statistics = input()->definition().statistics;
        if (statistics && statistics->rows_known && statistics->rows <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            result.num_rows = static_cast<int64_t>(statistics->rows);
        // Stored file bytes are not Spark FileScan size estimates.
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    Fields fields_;
};
class NativeFixedScanBuilder final : public c::ScanBuilder {
    using Fields = c::PlanningFields<cppgc::Member<const NativeFixedInput>, c::QualifiedNative<c::PlanSchema>, SplitStored>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<NativeFixedScanBuilder>;
    static GCArgs prepare(Access &access, Input input, c::PlanSchema schema, NativeFixedSplitProvider split) {
        return {Fields({access.member(input), c::qualify_native(std::move(schema)),
            c::FieldCodec<NativeFixedSplitProvider>::store(access, std::move(split))})};
    }
public:
    NativeFixedScanBuilder(Access &access, GCArgs &&args) noexcept : ScanBuilder(access), fields_(std::move(args.fields)) {}
    c::Scan::Ptr build() const override {
        auto access = execution::CurrentAccess::get();
        return c::NodeFactory<NativeFixedScan>::make(access, access.local(fields_.get<0>()), fields_.get<1>().get(),
            c::FieldRead<SplitStored>::read(access, fields_.get<2>()));
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    Fields fields_;
};
}
void validate_native_fixed_scan(const c::Scan &scan, const BoundRelation &relation) {
    const auto *native = dynamic_cast<const NativeFixedScan *>(&scan);
    if (!native || native->input()->table_name() != relation.table)
        throw c::UnsupportedScanPath("native optimizer requires its actual fixed-source Scan");
    native_query_detail::require_fixed_native_source(relation, native->input()->catalog());
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(Access &access, TableCatalog fixed, NativeFixedSplitProvider split) {
    if (!split) throw std::invalid_argument("native fixed source requires a split provider");
    using Captures = std::tuple<c::QualifiedNative<NativeFixedCatalogValue>, NativeFixedSplitProvider>;
    return NativeQueryTable::ReadBuilder::make(access,
        Captures(c::qualify_native(NativeFixedCatalogValue(std::move(fixed))), std::move(split)),
        +[](Access &access, const Captures &captures, const BoundRelation &relation,
                const c::CaseInsensitiveStringMap &) -> execution::PlanningBorrow<const c::ScanBuilder> {
            const auto &catalog = std::get<0>(captures).get();
            native_query_detail::require_fixed_native_source(relation, catalog.get());
            auto input = c::NodeFactory<NativeFixedInput>::make(access, catalog, relation.table);
            auto table = c::NodeFactory<NativeQueryTable>::make(access, relation);
            return c::NodeFactory<NativeFixedScanBuilder>::make(access, input, table->schema(), std::get<1>(captures));
        });
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(Access &access, TableCatalog fixed) {
    auto split = NativeFixedSplitProvider::make(access, std::tuple<>{},
        +[](Access &, const std::tuple<> &, p::SourcePartitionDomain domain) { return p::fixed_source_domain_partitions(domain); });
    return make_native_fixed_read_builder(access, std::move(fixed), std::move(split));
}
} // namespace cspark
