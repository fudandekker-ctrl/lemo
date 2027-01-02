#include "lemo/common/ndv.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/plan/fixed_statistics.hpp"
#include "lemo/catalyst/connector/read/supports_report_statistics.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "../shared/fixed_source.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/common/types/date.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/common/types/row/tuple_data_layout.hpp>
#include <algorithm>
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
NativeFixedInput::GCArgs NativeFixedInput::prepare(Access &, NativeFixedCatalogValue fixed,
        std::string table_name, const std::set<std::string> &excluded_locations) {
    const auto &definition = fixed.get().at(table_name);
    auto ranges = native_query_detail::fixed_source_ranges(definition, definition.schema);
    bool empty = definition.empty_source;
    if (!excluded_locations.empty()) {
        if (!definition.snapshot || empty)
            throw std::invalid_argument("fixed-source pruning requires a pinned nonempty snapshot");
        std::set<std::string> unmatched = excluded_locations;
        ranges.erase(std::remove_if(ranges.begin(), ranges.end(), [&](const auto &range) {
            if (!excluded_locations.count(range.location)) return false;
            unmatched.erase(range.location);
            return true;
        }), ranges.end());
        if (!unmatched.empty())
            throw std::invalid_argument("fixed-source pruning excluded a location outside the pinned source");
        empty = ranges.empty();
    }
    return {Fields({c::qualify_native(std::move(fixed)), std::move(table_name),
        c::qualify_native(std::move(ranges)), empty})};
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
        const auto domain = input->read_domain();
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
static void set_range(c::ScanColumnStatistics &report, const duckdb::LogicalType &native, int64_t low, int64_t high) {
    const auto endpoint = [&](int64_t value) {
        return native == duckdb::LogicalType::DATE ?
            duckdb::Value::DATE(duckdb::date_t(static_cast<int32_t>(value))) :
            duckdb::Value::Numeric(native, value);
    };
    report.min = endpoint(low);
    report.max = endpoint(high);
}

// Preserve the first rejection for diagnostics, even if another key succeeds.
static const char *add_column_costs(c::ScanStatistics &result, const TableDefinition &source,
                                    const FixedColumnCosts &costs) {
    const char *reason = nullptr;
    for (const auto &item : costs.manifest) {
        const auto field = std::find_if(source.schema.begin(), source.schema.end(),
            [&](const auto &f) { return f.id == item.field_id && f.type == item.type; });
        if (field == source.schema.end() || (item.nulls && *item.nulls > costs.rows)) {
            if (!reason) reason = "invalid-manifest-column";
            continue;
        }
        c::ScanColumnStatistics report;
        if (item.nulls) report.null_count = static_cast<int64_t>(*item.nulls);
        if (item.minimum && item.maximum && item.nulls != costs.rows &&
                statistics_valid_range(field->type, *item.minimum, *item.maximum))
            set_range(report, decode_duckdb_type(field->type), *item.minimum, *item.maximum);
        if (report.null_count || report.min)
            result.column_stats.emplace(std::vector<std::string>{field->name}, std::move(report));
    }
    for (const auto &field : source.schema) {
        const auto it = costs.columns.find(field.id);
        if (it == costs.columns.end() || decode_duckdb_type(field.type) != duckdb::LogicalType::BIGINT) continue;
        const auto &sample = it->second;
        const NdvIdentity expected{source.snapshot->table_id, source.snapshot->metadata_uri, "whole-table",
            field.id, field.type, "approx_count_distinct", duckdb::DuckDB::LibraryVersion()};
        const auto estimate = Ndv::estimate(sample.ndv, expected, costs.rows, sample.nulls);
        const auto ndv = estimate.for_cost();
        // Two zero NDVs cannot supply the denominator for join estimation.
        if (!ndv || !*ndv) {
            if (!reason) reason = ndv ? "zero-cost-ndv" : statistics_unavailable_name(estimate.evidence().unavailable);
            continue;
        }
        auto &report = result.column_stats[{field.name}];
        if (report.null_count && uint64_t(*report.null_count) != sample.nulls) {
            if (!reason) reason = "conflicting-null-counts";
            continue;
        }
        report.distinct_count = static_cast<int64_t>(*ndv);
        report.null_count = static_cast<int64_t>(sample.nulls);
    }
    return !reason && result.column_stats.empty() ? "no-matching-key" : reason;
}

class NativeFixedScan final : public c::SupportsRuntimeV2Filtering, public c::SupportsReportStatistics {
    using Fields = c::PlanningFields<cppgc::Member<const NativeFixedInput>, c::QualifiedNative<c::PlanSchema>, cppgc::Member<const c::Batch>, SplitStored,
        c::QualifiedNative<NativeFixedPartitionCatalog>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<NativeFixedScan>;
    static GCArgs prepare(Access &access, Input input, c::PlanSchema schema, NativeFixedSplitProvider split,
            NativeFixedPartitionCatalog partition_values) {
        auto batch = c::NodeFactory<NativeFixedBatch>::make(access, input, split);
        return {Fields({access.member(input), c::qualify_native(std::move(schema)), access.member(c::Batch::Ptr(batch)), c::FieldCodec<NativeFixedSplitProvider>::store(access, split),
            c::qualify_native(std::move(partition_values))})};
    }
public:
    NativeFixedScan(Access &access, GCArgs &&args) noexcept : SupportsRuntimeV2Filtering(access), fields_(std::move(args.fields)) {}
    Input input() const {
        auto access = execution::CurrentAccess::get();
        return access.local(selected_input_ ? selected_input_ : fields_.get<0>());
    }
    c::PlanSchema read_schema() const override { return fields_.get<1>().get(); }
    std::string description() const override { return "NativeFixedScan"; }
    c::Batch::Ptr to_batch() const override {
        auto access = execution::CurrentAccess::get();
        return access.local(selected_batch_ ? selected_batch_ : fields_.get<2>());
    }
    References filter_attributes() const override {
        auto access = execution::CurrentAccess::get();
        const auto field = pruning_field();
        if (!field) return {};
        return {c::NodeFactory<c::connector::FieldReference>::make(access, std::vector<std::string>{field->name})};
    }
    c::PlanningBorrow<const c::SupportsRuntimeV2Filtering> copy_for_runtime_filtering() const override {
        auto access = execution::CurrentAccess::get();
        return c::NodeFactory<NativeFixedScan>::make(access, access.local(fields_.get<0>()),
            read_schema(), c::FieldRead<SplitStored>::read(access, fields_.get<3>()), fields_.get<4>().get());
    }
    void filter(const Predicates &predicates) const override {
        auto access = execution::CurrentAccess::get();
        const auto field = pruning_field();
        if (!field || selected_input_) return;
        const auto base = access.local(fields_.get<0>());
        const auto &values = fields_.get<4>().get().at(base->table_name()).values;
        const auto &key_type = field->type;
        std::set<std::string> excluded;
        for (auto predicate : predicates) {
            if (predicate->name() != "IN") continue;
            const auto arguments = predicate->children();
            if (arguments.empty()) continue;
            const auto reference = access.cast<const c::connector::NamedReference>(arguments.front());
            if (!reference || reference->field_names() != std::vector<std::string>{field->name}) continue;
            std::set<int64_t> keys;
            bool supported = true;
            for (size_t i = 1; i < arguments.size(); ++i) {
                const auto literal = access.cast<const c::connector::Literal>(arguments[i]);
                if (!literal || literal->value().type() != key_type) {
                    supported = false;
                    break;
                }
                if (!literal->value().IsNull()) {
                    const auto &value = literal->value();
                    keys.insert(key_type == duckdb::LogicalType::INTEGER ? value.GetValue<int32_t>() :
                        value.GetValue<int64_t>());
                }
            }
            if (!supported) continue;
            for (const auto &range : base->ranges()) {
                const auto value = values.find(p::fixed_source_uri(range.location));
                if (value != values.end() && (!value->second || !keys.count(*value->second)))
                    excluded.insert(range.location);
            }
        }
        if (excluded.empty()) return;
        auto selected = c::NodeFactory<NativeFixedInput>::make(access, base->catalog_value(), base->table_name(), excluded);
        auto split = c::FieldRead<SplitStored>::read(access, fields_.get<3>());
        auto batch = c::NodeFactory<NativeFixedBatch>::make(access, selected, split);
        selected_input_ = access.member(selected);
        selected_batch_ = access.member(c::Batch::Ptr(batch));
    }
    std::optional<int64_t> runtime_filter_cost_row_count() const override {
        if (selected_input_) return {};
        const auto rows = fixed_statistics(input()->definition()).summary.rows;
        if (rows && *rows <= uint64_t(INT64_MAX)) return static_cast<int64_t>(*rows);
        return {};
    }
    c::ScanStatistics estimate_statistics() const override {
        c::ScanStatistics result;
        const auto unavailable = [&](const char *reason) { trace_statistics(result, reason, reason, reason); };
        // Runtime pruning owns a different file bag. Do not transfer whole-source
        // facts to it, even when the pinned snapshot itself is unchanged.
        if (selected_input_) {
            unavailable("runtime-pruned");
            return result;
        }
        const auto fixed = input();
        const auto &source = fixed->definition();
        const auto *candidate = !source.statistics && source.selected_file_rows ?
            fixed->catalog_value().costs(fixed->table_name()) : nullptr;
        const auto view = fixed_statistics(source, candidate);
        const auto *statistics = view.facts;
        if (view.summary.estimated_rows) {
            const auto rows = *view.summary.estimated_rows;
            if (rows > uint64_t(INT64_MAX)) {
                unavailable("row-count-overflow");
                return result;
            }
            result.num_rows = static_cast<int64_t>(rows);
            // Iceberg SparkSchemaUtil.estimateSize with the same native widths
            // and row header as Catalyst EstimationUtils::get_size_per_row.
            uint64_t width = 8;
            for (const auto &field : fields_.get<1>().get().fields) {
                duckdb::TupleDataLayout layout;
                layout.Initialize({field.data_type}, duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
                if (layout.GetDataWidth() > uint64_t(INT64_MAX) - width) {
                    trace_statistics(result, nullptr, "width-overflow", "width-overflow");
                    return result;
                }
                width += layout.GetDataWidth();
            }
            if (rows <= uint64_t(INT64_MAX) / width)
                result.size_in_bytes = static_cast<int64_t>(rows * width);
            const auto reason = view.costs ? add_column_costs(result, source, *view.costs) :
                candidate ? "cost-input-mismatch" : "no-column-costs";
            trace_statistics(result, nullptr, "size-overflow", reason);
            return result;
        }
        if (view.summary.rows && *view.summary.rows <= uint64_t(INT64_MAX))
            result.num_rows = static_cast<int64_t>(*view.summary.rows);
        // Stored file bytes are not Spark FileScan size estimates.
        if (!statistics) {
            unavailable(!source.snapshot ? "missing-snapshot" :
                source.selected_file_rows ? "inconsistent-empty-source" : "missing-file-rows");
            return result;
        }
        const bool tracing = lemo_query_trace_enabled();
        ColumnDiagnostic rejected, missing;
        const auto count = [&](const std::optional<uint64_t> &value, const StatisticsEvidence &evidence)
                -> std::optional<int64_t> {
            if (!value || !statistics_value_known(evidence) || *value > uint64_t(std::numeric_limits<int64_t>::max()) ||
                    (statistics->rows_known && *value > statistics->rows)) return {};
            return static_cast<int64_t>(*value);
        };
        for (const auto &field : input()->definition().schema) {
            const auto found = statistics->columns.find(field.id);
            if (found == statistics->columns.end()) continue;
            if (found->second.type != field.type) {
                if (tracing && !rejected.reason) rejected.reason = "type-mismatch";
                continue;
            }
            const auto &column = found->second;
            c::ScanColumnStatistics report;
            const auto distinct = Ndv::source(*statistics, field);
            const auto ndv = distinct.exact();
            if (ndv && *ndv <= uint64_t(INT64_MAX)) report.distinct_count = static_cast<int64_t>(*ndv);
            report.null_count = count(column.null_count, column.null_evidence);
            if (statistics_has_exact_range(column, field.type))
                set_range(report, decode_duckdb_type(field.type), *column.minimum, *column.maximum);
            if (tracing && !rejected.reason)
                diagnose_column(column, distinct, report, rejected, missing);
            if (const auto type = decode_duckdb_type(field.type);
                    (type == duckdb::LogicalType::VARCHAR || type == duckdb::LogicalType::BLOB) &&
                    column.average_width && *column.average_width >= 0 && statistics_value_known(column.width_evidence)) {
                const auto width = std::ceil(*column.average_width);
                if (std::isfinite(width) && width >= 0 && width < double(std::numeric_limits<int64_t>::max()))
                    report.avg_len = static_cast<int64_t>(width);
            }
            if (report.distinct_count || report.null_count || report.min || report.max || report.avg_len)
                result.column_stats.emplace(std::vector<std::string>{field.name}, std::move(report));
        }
        if (tracing) {
            auto issue = rejected.reason ? rejected : missing;
            if (!issue.reason && result.column_stats.empty()) {
                const auto why = statistics->column_evidence.unavailable;
                issue.reason = why == StatisticsUnavailable::None ? "no-usable-columns" : statistics_unavailable_name(why);
            }
            trace_statistics(result, statistics->rows_known ? "row-count-overflow" : "unknown-table-rows",
                             "no-logical-size", issue.reason, issue.metric);
        }
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override {
        fields_.Trace(visitor);
        visitor->Trace(selected_input_);
        visitor->Trace(selected_batch_);
    }
private:
    struct ColumnDiagnostic {
        const char *metric = nullptr;
        const char *reason = nullptr;
    };
    // A missing statistic can have a concrete cause even when its siblings
    // are usable. Prefer the first rejected value over any missing value.
    static void diagnose_column(const ColumnStatistics &column, const Ndv &distinct,
            const c::ScanColumnStatistics &report, ColumnDiagnostic &rejected, ColumnDiagnostic &missing) noexcept {
        if (column.distinct_count && !report.distinct_count)
            rejected = {"ndv", distinct.exact() ? "ndv-overflow" : statistics_unavailable_name(distinct.evidence().unavailable)};
        else if (column.null_count && !report.null_count)
            rejected = {"null-count", "invalid-null-count"};
        else if ((column.minimum || column.maximum) && !report.min)
            rejected = {"min-max", "no-exact-range"};
        if (rejected.reason || missing.reason) return;
        const auto absent = [&](const char *metric, StatisticsUnavailable why) {
            if (!missing.reason && why != StatisticsUnavailable::None && why != StatisticsUnavailable::NotCollected &&
                    why != StatisticsUnavailable::NotApplicable)
                missing = {metric, statistics_unavailable_name(why)};
        };
        if (!column.distinct_count) absent("ndv", distinct.evidence().unavailable);
        if (!column.null_count) absent("null-count", column.null_evidence.unavailable);
        if (!column.minimum && !column.maximum) absent("min-max", column.range_evidence.unavailable);
    }
    void trace_statistics(const c::ScanStatistics &result, const char *rows_reason,
                          const char *bytes_reason, const char *column_reason, const char *metric = nullptr) const noexcept {
        log_planning_decision("planning", "fixed_scan_statistics", [&](LogRecord &record) {
            const auto fixed = input();
            const bool table = fixed->definition().statistics.has_value();
            record.field("source", fixed->table_name());
            if (result.num_rows) {
                record.field("rows", uint64_t(*result.num_rows))
                    .field("rows_source", table ? "table-statistics" : "selected-file-rows");
            } else record.field("rows_reason", rows_reason);
            if (result.size_in_bytes) {
                record.field("logical_bytes", uint64_t(*result.size_in_bytes))
                    .field("bytes_source", "rows-times-read-width");
            } else record.field("bytes_source", "default").field("bytes_reason", bytes_reason);
            uint64_t nulls = 0, ranges = 0, ndvs = 0;
            for (const auto &entry : result.column_stats) {
                const auto &column = entry.second;
                nulls += column.null_count.has_value();
                ranges += column.min && column.max;
                ndvs += column.distinct_count.has_value();
            }
            record.field("null_count_columns", nulls).field("min_max_columns", ranges).field("ndv_columns", ndvs);
            if (!result.column_stats.empty()) {
                const auto *costs = fixed->catalog_value().costs(fixed->table_name());
                const bool manifest = costs && !costs->manifest.empty();
                record.field("columns_source", table ? "table-statistics" : !manifest ? "whole-table-costs" :
                    ndvs ? "manifest-and-ndv" : "manifest");
            }
            if (column_reason) record.field("column_reason", column_reason);
            if (metric) record.field("column_metric", metric);
        });
    }
    std::optional<DuckDBColumn> pruning_field() const {
        const auto base = execution::CurrentAccess::get().local(fields_.get<0>());
        const auto &definition = base->definition();
        const auto &catalog = fields_.get<4>().get();
        const auto selected = catalog.find(base->table_name());
        if (selected == catalog.end() || !definition.snapshot || selected->second.values.empty()) return {};
        const auto &snapshot = *definition.snapshot;
        const auto &witness = selected->second.snapshot;
        if (witness.table_id != snapshot.table_id || witness.catalog_revision != snapshot.catalog_revision ||
            witness.metadata_uri != snapshot.metadata_uri || witness.snapshot_id != snapshot.snapshot_id) return {};
        for (const auto &field : definition.schema) {
            if (field.id != selected->second.field_id) continue;
            auto type = decode_duckdb_type(field.type);
            if (type == duckdb::LogicalType::INTEGER || type == duckdb::LogicalType::BIGINT)
                return DuckDBColumn{field.id, field.name, std::move(type), field.nullable};
            break;
        }
        return {};
    }
    Fields fields_;
    mutable cppgc::Member<const NativeFixedInput> selected_input_;
    mutable cppgc::Member<const c::Batch> selected_batch_;
};
class NativeFixedScanBuilder final : public c::ScanBuilder {
    using Fields = c::PlanningFields<cppgc::Member<const NativeFixedInput>, c::QualifiedNative<c::PlanSchema>, SplitStored, bool, c::QualifiedNative<NativeFixedPartitionCatalog>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<NativeFixedScanBuilder>;
    static GCArgs prepare(Access &access, Input input, c::PlanSchema schema, NativeFixedSplitProvider split, bool shared, NativeFixedPartitionCatalog partition_values) {
        return {Fields({access.member(input), c::qualify_native(std::move(schema)),
            c::FieldCodec<NativeFixedSplitProvider>::store(access, std::move(split)), shared, c::qualify_native(std::move(partition_values))})};
    }
public:
    NativeFixedScanBuilder(Access &access, GCArgs &&args) noexcept : ScanBuilder(access), fields_(std::move(args.fields)) {}
    Input input() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
    c::Scan::Ptr build() const override {
        auto access = execution::CurrentAccess::get();
        if (scan_) return access.local(scan_);
        c::Scan::Ptr scan = c::NodeFactory<NativeFixedScan>::make(access, access.local(fields_.get<0>()),
            fields_.get<1>().get(), c::FieldRead<SplitStored>::read(access, fields_.get<2>()), fields_.get<4>().get());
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

class FixedGroupScanBuilder final : public c::ScanBuilder {
    using Delegate = cppgc::Member<const c::ScanBuilder>;
    using GCArgs = Delegate;
    friend struct c::NodeFactory<FixedGroupScanBuilder>;
    static Delegate prepare(Access &access, c::PlanningBorrow<const c::ScanBuilder> delegate) {
        if (!delegate) throw c::UnsupportedScanPath("fixed group operation returned no scan builder");
        return access.member(delegate);
    }
public:
    FixedGroupScanBuilder(Access &access, Delegate &&delegate) noexcept
        : ScanBuilder(access), delegate_(std::move(delegate)) {}
    c::Scan::Ptr build() const override {
        auto access = c::CurrentAccess::get();
        if (!scan_) {
            const auto result = access.local(delegate_)->build();
            if (!result) throw c::UnsupportedScanPath("fixed group operation returned no scan");
            scan_ = access.member(result);
        }
        return access.local(scan_);
    }
    c::Scan::Ptr configured_scan() const { return c::CurrentAccess::get().local(scan_); }
    void Trace(cppgc::Visitor *visitor) const override {
        visitor->Trace(delegate_);
        visitor->Trace(scan_);
    }
private:
    const Delegate delegate_;
    mutable cppgc::Member<const c::Scan> scan_;
};

class FixedGroupOperation final : public c::connector::RowLevelOperation {
    using Read = c::FieldCodec<NativeQueryTable::ReadBuilder>::Stored;
    using Write = c::FieldCodec<FixedGroupWriteBuilder>::Stored;
    using Fields = c::PlanningFields<c::QualifiedNative<BoundRelation>, Command, Read, Write>;
    using GCArgs = Fields;
    friend struct c::NodeFactory<FixedGroupOperation>;
    static Fields prepare(Access &access, BoundRelation source, Command command,
            NativeQueryTable::ReadBuilder read, FixedGroupWriteBuilder write) {
        return Fields({c::qualify_native(std::move(source)), command,
            c::FieldCodec<NativeQueryTable::ReadBuilder>::store(access, read),
            c::FieldCodec<FixedGroupWriteBuilder>::store(access, write)});
    }
public:
    FixedGroupOperation(Access &access, Fields &&fields) noexcept
        : RowLevelOperation(access), fields_(std::move(fields)) {}
    Command command() const override { return fields_.get<1>(); }
    c::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &options) const override {
        auto access = c::CurrentAccess::get();
        if (!scan_) {
            const auto provider = c::FieldRead<Read>::read(access, fields_.get<2>());
            scan_ = access.member(c::NodeFactory<FixedGroupScanBuilder>::make(access, provider(source(), options)));
        }
        return access.local(scan_);
    }
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr info) const override {
        return write_builder(info, false);
    }
    c::connector::WriteBuilder::Ptr new_write_builder_without_target_scan(
            c::connector::LogicalWriteInfo::Ptr info) const override {
        return write_builder(info, true);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        fields_.Trace(visitor);
        visitor->Trace(scan_);
    }
private:
    c::connector::WriteBuilder::Ptr write_builder(c::connector::LogicalWriteInfo::Ptr info,
            bool target_scan_eliminated) const {
        auto access = c::CurrentAccess::get();
        const auto scan = scan_ ? access.local(scan_)->configured_scan() : c::Scan::Ptr{};
        if ((!scan && !target_scan_eliminated) || !info)
            throw std::logic_error("fixed group write requires its configured scan and write information");
        const auto input = scan ? validate_native_fixed_scan(*scan, source()) : Input{};
        const auto provider = c::FieldRead<Write>::read(access, fields_.get<3>());
        auto writer = provider(source(), command(), scan, input, info);
        if (!writer) throw std::logic_error("fixed group operation returned no write builder");
        return writer;
    }
    const BoundRelation &source() const { return fields_.get<0>().get(); }
    const Fields fields_;
    mutable cppgc::Member<const FixedGroupScanBuilder> scan_;
};

class FixedGroupOperationBuilder final : public c::connector::RowLevelOperationBuilder {
    using Operation = cppgc::Member<const FixedGroupOperation>;
    using GCArgs = Operation;
    friend struct c::NodeFactory<FixedGroupOperationBuilder>;
    static Operation prepare(Access &access, c::PlanningBorrow<const FixedGroupOperation> operation) {
        return access.member(operation);
    }
public:
    FixedGroupOperationBuilder(Access &access, Operation &&operation) noexcept
        : RowLevelOperationBuilder(access), operation_(std::move(operation)) {}
    c::connector::RowLevelOperation::Ptr build() const override { return c::CurrentAccess::get().local(operation_); }
    void Trace(cppgc::Visitor *visitor) const override { visitor->Trace(operation_); }
private:
    const Operation operation_;
};
}
NativeRowLevelQueryTable::OperationBuilder make_fixed_group_operation_builder(Access &access,
        NativeQueryTable::ReadBuilder read, FixedGroupWriteBuilder write) {
    if (!read || !write) throw std::invalid_argument("fixed group operation requires scan and write providers");
    using Capture = std::tuple<NativeQueryTable::ReadBuilder, FixedGroupWriteBuilder>;
    return NativeRowLevelQueryTable::OperationBuilder::make(access, Capture(std::move(read), std::move(write)),
        [](Access &access, const Capture &capture, const BoundRelation &source,
                c::connector::RowLevelOperationInfo::Ptr info) -> c::connector::RowLevelOperationBuilder::Ptr {
            const auto operation = c::NodeFactory<FixedGroupOperation>::make(access, source, info->command(),
                std::get<0>(capture), std::get<1>(capture));
            return c::NodeFactory<FixedGroupOperationBuilder>::make(access, operation);
        });
}
Input validate_native_fixed_scan(const c::Scan &scan, const BoundRelation &relation) {
    const auto *native = dynamic_cast<const NativeFixedScan *>(&scan);
    if (!native)
        throw c::UnsupportedScanPath("native optimizer requires its actual fixed-source Scan");
    const auto input = native->input();
    if (input->table_name() != relation.table)
        throw c::UnsupportedScanPath("native optimizer requires its actual fixed-source Scan");
    native_query_detail::require_fixed_native_source(relation, input->catalog());
    return input;
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(Access &access, TableCatalog fixed,
        NativeFixedSplitProvider split, bool share_fixed_scans, NativeFixedPartitionCatalog partition_values,
        FixedCostCatalog costs) {
    return NativeFixedCatalogValue(std::move(fixed), std::move(costs)).read_builder(
        access, std::move(split), share_fixed_scans, std::move(partition_values));
}

NativeQueryTable::ReadBuilder NativeFixedCatalogValue::read_builder(Access &access, NativeFixedSplitProvider split,
        bool share_fixed_scans, NativeFixedPartitionCatalog partition_values) const {
    if (!split) throw std::invalid_argument("native fixed source requires a split provider");
    using Cache = execution::PlanningBorrow<const FixedScanBuilders>;
    using Captures = std::tuple<c::QualifiedNative<NativeFixedCatalogValue>, NativeFixedSplitProvider, Cache, c::QualifiedNative<NativeFixedPartitionCatalog>>;
    const auto cache = share_fixed_scans && partition_values.empty() ?
        Cache(c::NodeFactory<FixedScanBuilders>::make(access)) : Cache{};
    return NativeQueryTable::ReadBuilder::make(access,
        Captures(c::qualify_native(NativeFixedCatalogValue(*this)), std::move(split), cache,
            c::qualify_native(std::move(partition_values))),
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
                c::NodeFactory<NativeFixedScanBuilder>::make(access, input, table->schema(), std::get<1>(captures), bool(cache), std::get<3>(captures).get());
            if (cache) cache->builders.emplace(relation.table, access.member(builder));
            return builder;
        });
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(Access &access, TableCatalog fixed) {
    auto split = NativeFixedSplitProvider::make(access, std::tuple<>{},
        +[](Access &, const std::tuple<> &, p::SourcePartitionDomain domain) { return p::fixed_source_domain_partitions(domain); });
    return make_native_fixed_read_builder(access, std::move(fixed), std::move(split));
}
execution::PlanningBorrow<const NativeFixedInput> native_fixed_read_input(
        const NativeQueryTable &table, const c::CaseInsensitiveStringMap &options) {
    if (!table.capabilities().count(c::TableCapability::BATCH_READ)) return {};
    const auto builder = execution::CurrentAccess::get().cast<const NativeFixedScanBuilder>(table.new_scan_builder(options));
    return builder ? builder->input() : execution::PlanningBorrow<const NativeFixedInput>{};
}
} // namespace lemo
