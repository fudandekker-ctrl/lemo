#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/catalyst/connector/read/supports_report_statistics.hpp"
#include "../shared/fixed_source.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/common/types/date.hpp>
#include <cmath>
#include <limits>
#include <map>
#include <stdexcept>

namespace lemo {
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
        if (!statistics) return result;
        const auto known_fact = [](const StatisticsEvidence &evidence) {
            return evidence.unavailable == StatisticsUnavailable::None &&
                (evidence.origin == StatisticsOrigin::Provided || evidence.origin == StatisticsOrigin::ParquetFooter ||
                 evidence.origin == StatisticsOrigin::FullScan || evidence.origin == StatisticsOrigin::Derived);
        };
        const auto count = [&](const std::optional<uint64_t> &value, const StatisticsEvidence &evidence)
                -> std::optional<int64_t> {
            if (!value || !known_fact(evidence) || *value > uint64_t(std::numeric_limits<int64_t>::max()) ||
                    (statistics->rows_known && *value > statistics->rows)) return {};
            return static_cast<int64_t>(*value);
        };
        for (const auto &field : input()->definition().schema) {
            const auto found = statistics->columns.find(field.id);
            if (found == statistics->columns.end() || found->second.type != field.type) continue;
            const auto &column = found->second;
            c::ScanColumnStatistics report;
            report.distinct_count = count(column.distinct_count, column.ndv_evidence);
            report.null_count = count(column.null_count, column.null_evidence);
            if (statistics->rows_known && column.null_count && report.distinct_count && report.null_count &&
                    uint64_t(*report.distinct_count) > statistics->rows - *column.null_count)
                report.distinct_count.reset();
            if (statistics_has_exact_range(column, field.type)) {
                const auto type = decode_duckdb_type(field.type);
                const auto endpoint = [&](int64_t value) {
                    return field.type.kind == TypeKind::Date ?
                        duckdb::Value::DATE(duckdb::date_t(static_cast<int32_t>(value))) :
                        duckdb::Value::Numeric(type, value);
                };
                report.min = endpoint(*column.minimum); report.max = endpoint(*column.maximum);
            }
            if ((field.type.kind == TypeKind::Varchar || field.type.kind == TypeKind::Blob) &&
                    column.average_width && *column.average_width >= 0 && known_fact(column.width_evidence)) {
                const auto width = std::ceil(*column.average_width);
                if (std::isfinite(width) && width >= 0 && width < double(std::numeric_limits<int64_t>::max()))
                    report.avg_len = static_cast<int64_t>(width);
            }
            if (report.distinct_count || report.null_count || report.min || report.max || report.avg_len)
                result.column_stats.emplace(std::vector<std::string>{field.name}, std::move(report));
        }
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    Fields fields_;
};
class NativeFixedScanBuilder final : public c::ScanBuilder {
    using Fields = c::PlanningFields<cppgc::Member<const NativeFixedInput>, c::QualifiedNative<c::PlanSchema>, SplitStored, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<NativeFixedScanBuilder>;
    static GCArgs prepare(Access &access, Input input, c::PlanSchema schema, NativeFixedSplitProvider split, bool shared) {
        return {Fields({access.member(input), c::qualify_native(std::move(schema)),
            c::FieldCodec<NativeFixedSplitProvider>::store(access, std::move(split)), shared})};
    }
public:
    NativeFixedScanBuilder(Access &access, GCArgs &&args) noexcept : ScanBuilder(access), fields_(std::move(args.fields)) {}
    c::Scan::Ptr build() const override {
        auto access = execution::CurrentAccess::get();
        if (scan_) return access.local(scan_);
        c::Scan::Ptr scan = c::NodeFactory<NativeFixedScan>::make(access, access.local(fields_.get<0>()),
            fields_.get<1>().get(), c::FieldRead<SplitStored>::read(access, fields_.get<2>()));
        if (fields_.get<3>()) scan_ = access.member(scan);
        return scan;
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); visitor->Trace(scan_); }
private:
    Fields fields_;
    mutable cppgc::Member<const c::Scan> scan_;
};
class FixedScanBuilders final : public execution::PlanningHeapObject {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<FixedScanBuilders>;
    static GCArgs prepare(Access &) { return {}; }
public:
    FixedScanBuilders(Access &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void Trace(cppgc::Visitor *visitor) const override {
        for (const auto &entry : builders) visitor->Trace(entry.second);
    }
    mutable std::map<std::string, cppgc::Member<const c::ScanBuilder>> builders;
};
}
void validate_native_fixed_scan(const c::Scan &scan, const BoundRelation &relation) {
    const auto *native = dynamic_cast<const NativeFixedScan *>(&scan);
    if (!native || native->input()->table_name() != relation.table)
        throw c::UnsupportedScanPath("native optimizer requires its actual fixed-source Scan");
    native_query_detail::require_fixed_native_source(relation, native->input()->catalog());
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(Access &access, TableCatalog fixed,
        NativeFixedSplitProvider split, bool share_fixed_scans) {
    if (!split) throw std::invalid_argument("native fixed source requires a split provider");
    using Cache = execution::PlanningBorrow<const FixedScanBuilders>;
    using Captures = std::tuple<c::QualifiedNative<NativeFixedCatalogValue>, NativeFixedSplitProvider, Cache>;
    return NativeQueryTable::ReadBuilder::make(access,
        Captures(c::qualify_native(NativeFixedCatalogValue(std::move(fixed))), std::move(split),
            share_fixed_scans ? Cache(c::NodeFactory<FixedScanBuilders>::make(access)) : Cache{}),
        +[](Access &access, const Captures &captures, const BoundRelation &relation,
                const c::CaseInsensitiveStringMap &) -> execution::PlanningBorrow<const c::ScanBuilder> {
            const auto &catalog = std::get<0>(captures).get();
            native_query_detail::require_fixed_native_source(relation, catalog.get());
            const auto &cache = std::get<2>(captures);
            if (cache) {
                const auto found = cache->builders.find(relation.table);
                if (found != cache->builders.end()) return access.local(found->second);
            }
            auto input = c::NodeFactory<NativeFixedInput>::make(access, catalog, relation.table);
            auto table = c::NodeFactory<NativeQueryTable>::make(access, relation);
            execution::PlanningBorrow<const c::ScanBuilder> builder =
                c::NodeFactory<NativeFixedScanBuilder>::make(access, input, table->schema(), std::get<1>(captures), bool(cache));
            if (cache) cache->builders.emplace(relation.table, access.member(builder));
            return builder;
        });
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(Access &access, TableCatalog fixed) {
    auto split = NativeFixedSplitProvider::make(access, std::tuple<>{},
        +[](Access &, const std::tuple<> &, p::SourcePartitionDomain domain) { return p::fixed_source_domain_partitions(domain); });
    return make_native_fixed_read_builder(access, std::move(fixed), std::move(split));
}
} // namespace lemo
