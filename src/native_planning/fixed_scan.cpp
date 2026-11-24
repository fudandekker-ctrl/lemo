#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/catalyst/connector/read/supports_report_statistics.hpp"
#include "fixed_source.hpp"
#include <limits>
#include <stdexcept>

namespace cspark {
namespace c = catalyst;
namespace p = physical;
NativeFixedInput::NativeFixedInput(std::shared_ptr<const TableCatalog> fixed, std::string table_name)
    : fixed_(std::move(fixed)), table_name_(std::move(table_name)),
      ranges_(native_query_detail::fixed_source_ranges(definition(), definition().schema)) {}
NativeFixedInputPartition::NativeFixedInputPartition(std::shared_ptr<const NativeFixedInput> input,
        p::PhysicalSourcePartition partition)
    : input_(std::move(input)), partition_(std::move(partition)) {}

class NativeFixedBatch final : public c::Batch {
public:
    NativeFixedBatch(std::shared_ptr<const NativeFixedInput> input, p::SourceDomainSplitProvider split)
        : input_(std::move(input)), split_(std::move(split)) {}
    Partitions plan_input_partitions() const override {
        const p::SourcePartitionDomain domain(input_->ranges(), input_->definition().empty_source);
        auto splits = split_(domain);
        p::validate_source_domain_partitions(domain, splits);
        // Validate the complete result before publishing any InputPartition.
        Partitions result;
        result.reserve(splits.size());
        for (auto &split : splits)
            result.push_back(std::shared_ptr<const NativeFixedInputPartition>(
                new NativeFixedInputPartition(input_, std::move(split))));
        return result;
    }
private:
    const std::shared_ptr<const NativeFixedInput> input_;
    const p::SourceDomainSplitProvider split_;
};
namespace {
class NativeFixedScan final : public c::Scan, public c::SupportsReportStatistics {
public:
    NativeFixedScan(std::shared_ptr<const NativeFixedInput> input, c::PlanSchema schema,
            p::SourceDomainSplitProvider split)
        : input_(std::move(input)), schema_(std::move(schema)), batch_(std::make_shared<NativeFixedBatch>(input_, std::move(split))) {}
    const std::shared_ptr<const NativeFixedInput> &input() const { return input_; }
    c::PlanSchema read_schema() const override { return schema_; }
    std::string description() const override { return "NativeFixedScan"; }
    c::Batch::Ptr to_batch() const override { return batch_; }
    c::ScanStatistics estimate_statistics() const override {
        c::ScanStatistics result;
        const auto &statistics = input_->definition().statistics;
        if (statistics && statistics->rows_known &&
            statistics->rows <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            result.num_rows = static_cast<int64_t>(statistics->rows);
        // Stored file bytes are not the Spark FileScan size estimate. Keep
        // size unknown until the backend has a supported estimation model.
        return result;
    }
private:
    const std::shared_ptr<const NativeFixedInput> input_;
    const c::PlanSchema schema_;
    const c::Batch::Ptr batch_;
};
class NativeFixedScanBuilder final : public c::ScanBuilder {
public:
    NativeFixedScanBuilder(std::shared_ptr<const NativeFixedInput> input, c::PlanSchema schema,
            p::SourceDomainSplitProvider split)
        : input_(std::move(input)), schema_(std::move(schema)), split_(std::move(split)) {}
    c::Scan::Ptr build() override { return std::make_shared<NativeFixedScan>(input_, schema_, split_); }
private:
    const std::shared_ptr<const NativeFixedInput> input_;
    const c::PlanSchema schema_;
    const p::SourceDomainSplitProvider split_;
};
}
void validate_native_fixed_scan(const c::Scan &scan, const BoundRelation &relation) {
    const auto *native = dynamic_cast<const NativeFixedScan *>(&scan);
    if (!native || native->input()->table_name() != relation.table)
        throw c::UnsupportedScanPath("native optimizer requires its actual fixed-source Scan");
    // Reuse the original schema/snapshot/source check. The immutable input
    // retains the authoritative catalog; no second source signature policy.
    native_query_detail::require_fixed_native_source(relation, *native->input()->fixed_);
}
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(TableCatalog fixed, p::SourceDomainSplitProvider split) {
    if (!split) throw std::invalid_argument("native fixed source requires a split provider");
    const auto owner = std::make_shared<const TableCatalog>(std::move(fixed));
    return [owner, split = std::move(split)](const BoundRelation &relation,
            const c::CaseInsensitiveStringMap &) -> std::unique_ptr<c::ScanBuilder> {
        native_query_detail::require_fixed_native_source(relation, *owner);
        // Options cannot override fixed files/schema/snapshot. No pushdown is
        // advertised; all original logical Filter/Project consumers remain.
        auto input = std::shared_ptr<const NativeFixedInput>(new NativeFixedInput(owner, relation.table));
        return std::make_unique<NativeFixedScanBuilder>(std::move(input), NativeQueryTable(relation).schema(), split);
    };
}
} // namespace cspark
