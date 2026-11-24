/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/catalog/supports_read.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/connector/read/supports_report_statistics.hpp"
#include <iostream>
#include <type_traits>
namespace {
namespace c = cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("required scan error was not preserved");
}
class Partition final : public c::InputPartition {};
class Batch final : public c::Batch {
public:
    mutable int plans = 0;
    Partitions plan_input_partitions() const override { ++plans; return partitions; }
    Partitions partitions;
};
class Scan : public c::Scan {
public:
    explicit Scan(c::PlanSchema schema) : schema_(std::move(schema)) {}
    c::PlanSchema read_schema() const override {
        if (fail_schema) throw std::runtime_error("scan schema failure");
        return schema_;
    }
    std::string description() const override { return "fixed test scan"; }
    bool fail_schema = false;
private:
    const c::PlanSchema schema_;
};
class BatchScan final : public Scan {
public:
    BatchScan(c::PlanSchema schema, c::Batch::Ptr batch) : Scan(std::move(schema)), batch_(std::move(batch)) {}
    c::Batch::Ptr to_batch() const override { ++batch_calls; return batch_; }
    mutable int batch_calls = 0;
private:
    const c::Batch::Ptr batch_;
};
class ReportingScan final : public c::Scan, public c::SupportsReportStatistics {
public:
    explicit ReportingScan(c::PlanSchema schema) : schema_(std::move(schema)) {}
    c::PlanSchema read_schema() const override { return schema_; }
    c::ScanStatistics estimate_statistics() const override {
        ++reports;
        if (fail) throw std::runtime_error("statistics provider failure");
        return reported;
    }
    c::ScanStatistics reported;
    mutable unsigned reports = 0;
    bool fail = false;
private:
    const c::PlanSchema schema_;
};
class Builder final : public c::ScanBuilder {
public:
    explicit Builder(c::Scan::Ptr scan) : scan_(std::move(scan)) {}
    c::Scan::Ptr build() override { ++builds; return scan_; }
    int builds = 0;
private:
    const c::Scan::Ptr scan_;
};
class Table final : public c::SupportsRead {
public:
    std::string name() const override { return "pinned_table"; }
    c::PlanSchema schema() const override { return fields; }
    std::vector<c::Column::Ptr> columns() const override {
        std::vector<c::Column::Ptr> result;
        for (const auto &field : fields.fields) {
            const auto comment = field.metadata.contains("comment") ? std::optional<std::string>(field.metadata.get<std::string>("comment")) : std::nullopt;
            result.push_back(c::Column::create(field.name, c::AnnotatedType(field.data_type, field.type_annotations), field.nullable, comment, std::nullopt));
        }
        return result;
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_READ}; }
    std::unique_ptr<c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &options) const override {
        ++builders;
        check(options.get("path") == std::optional<std::string>("fixed://object"), "scan options preserve case-insensitive lookup");
        return std::make_unique<Builder>(scan);
    }
    c::PlanSchema fields;
    c::Scan::Ptr scan;
    mutable int builders = 0;
};
std::shared_ptr<Table> table() {
    auto result = std::make_shared<Table>();
    const auto metadata = c::MetadataBuilder().put("comment", std::string("logical field")).build();
    result->fields.fields = {{"same", duckdb::LogicalType::INTEGER, true, metadata, {}},
        {"same", duckdb::LogicalType::BOOLEAN, false, {}, {}}};
    return result;
}
void metadata_and_identity() {
    static_assert(!std::is_base_of<c::MultiInstanceRelation, c::DataSourceV2ScanRelation>::value);
    auto source = table(); auto batch = std::make_shared<Batch>();
    auto partition = std::make_shared<Partition>(); batch->partitions = {partition, partition};
    auto scan = std::make_shared<BatchScan>(source->fields, batch); source->scan = scan;
    const c::CaseInsensitiveStringMap options({{"PaTh", "fixed://object"}});
    auto first = source->new_scan_builder(options), second = source->new_scan_builder(options);
    check(first.get() != second.get() && source->builders == 2, "each scan owns an independent builder");
    check(first->build() == scan && second->build() == scan, "builder publishes the concrete fixed scan");
    const auto relation = c::DataSourceV2Relation::create(source, {}, {}, options);
    const auto plan = std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, relation->output());
    check(plan->resolved() && plan->children().empty() && !plan->is_streaming(), "scan relation is a resolved batch leaf");
    check(plan->relation() == relation && plan->scan() == scan && plan->name() == relation->name(), "source and scan ownership retained");
    check(plan->output() == relation->output() && plan->output()[0]->expr_id() != plan->output()[1]->expr_id(),
        "duplicate displayed column names keep independent attribute identities");
    check(plan->schema().fields == source->fields.fields && plan->output()[0]->metadata() == source->fields.fields[0].metadata,
        "scan/output type nullability annotations and metadata preserved");
    check(scan->batch_calls == 0 && batch->plans == 0, "logical construction never materializes batch or partitions");
    auto clone = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(plan->clone());
    check(clone && clone->scan() == scan && clone->relation() == relation && clone->output() == plan->output() &&
        clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code(), "clone preserves scan identity and output ExprIds");
    auto renamed = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(plan->map_expressions([](const c::Expression::Ptr &expression) {
        return std::dynamic_pointer_cast<const c::Attribute>(expression)->with_name("renamed");
    }));
    check(renamed && renamed->output()[0]->name() == "renamed" && renamed->output()[0]->expr_id() == plan->output()[0]->expr_id() &&
        renamed->scan() == scan, "output rename does not create a different scan or identity");
    c::StatisticsOptions statistics; statistics.default_size_in_bytes = 123456;
    const auto unknown = plan->compute_stats(statistics);
    check(unknown.size_in_bytes == c::BigInt(123456) && !unknown.row_count && unknown.attribute_stats.size() == 0 && !unknown.is_runtime,
        "original unknown scan statistics do not fabricate rows or runtime facts");
    auto empty_options = std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, relation->output(), c::LogicalPlan::Expressions{}, c::SortOrder::Ordering{});
    check(empty_options->key_grouped_partitioning() && empty_options->key_grouped_partitioning()->empty() &&
        empty_options->ordering() && empty_options->ordering()->empty(), "optional empty property lists remain legal");
    check(!empty_options->fast_equals(*plan), "None and explicit empty Product fields are distinct");
    check(partition->preferred_locations().empty(), "default partition locality does not constrain execution");
    check(scan->to_batch()->plan_input_partitions() == batch->partitions && batch->partitions.size() == 2,
        "partition occurrence multiplicity remains provider-owned");
    rejects<c::UnsupportedScanPath>([&] { Scan(source->fields).to_batch(); });
}
void reported_statistics() {
    auto source = table();
    auto scan = std::make_shared<ReportingScan>(source->fields);
    auto relation = c::DataSourceV2Relation::create(source);
    auto plan = std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, relation->output());
    c::StatisticsOptions first; first.cbo_enabled = true; first.default_size_in_bytes = 111;
    scan->reported.num_rows = 10; scan->reported.size_in_bytes = 80;
    auto stats = plan->stats(first);
    check(stats.row_count == std::optional<c::BigInt>(10) && stats.size_in_bytes == c::BigInt(80) &&
        stats.attribute_stats.size() == 0 && !stats.is_runtime, "scan reporter must publish independent rows/bytes without invented column facts");
    auto clone = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(plan->clone());
    check(clone && clone->scan() == scan && clone->output() == plan->output() &&
        clone->compute_stats(first).row_count == stats.row_count, "reported scan clone must retain scan and output identity");
    plan->invalidate_stats_cache();
    scan->reported = {}; scan->reports = 0;
    stats = plan->stats(first);
    check(!stats.row_count && stats.size_in_bytes == c::BigInt(111), "absent reporter facts must preserve unknown rows/default bytes");
    auto second = first; second.default_size_in_bytes = 222;
    check(plan->stats(second).size_in_bytes == c::BigInt(111) && scan->reports == 1,
        "statistics cache must retain the first options until explicit invalidation");
    plan->invalidate_stats_cache();
    check(plan->stats(second).size_in_bytes == c::BigInt(222) && scan->reports == 2,
        "invalidation must recompute reporter/default from the new options");
    scan->reported.num_rows = 0; scan->reported.size_in_bytes = 0;
    stats = plan->compute_stats(first);
    check(stats.row_count == std::optional<c::BigInt>(0) && stats.size_in_bytes == c::BigInt(0),
        "known zero must remain distinct from absent facts");
    scan->reported.num_rows.reset(); scan->reported.size_in_bytes = 17;
    stats = plan->compute_stats(first);
    check(!stats.row_count && stats.size_in_bytes == c::BigInt(17), "known bytes cannot manufacture row count");
    scan->reported.num_rows = 7; scan->reported.size_in_bytes.reset();
    stats = plan->compute_stats(first);
    check(stats.row_count == std::optional<c::BigInt>(7) && stats.size_in_bytes == c::BigInt(111),
        "known rows cannot manufacture a logical byte estimate");
    scan->fail = true;
    rejects<std::runtime_error>([&] { plan->compute_stats(first); });
}
void invalid_schemas_and_properties() {
    auto source = table(); auto scan = std::make_shared<Scan>(source->fields);
    auto relation = c::DataSourceV2Relation::create(source);
    auto output = relation->output();
    rejects<std::invalid_argument>([&] { std::make_shared<c::DataSourceV2ScanRelation>(nullptr, scan, output); });
    rejects<std::invalid_argument>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, nullptr, output); });
    auto short_output = output; short_output.pop_back();
    rejects<std::invalid_argument>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, short_output); });
    auto null_output = output; null_output[0] = {};
    rejects<std::invalid_argument>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, null_output); });
    auto wrong_type = output; wrong_type[0] = std::make_shared<c::AttributeReference>("same", duckdb::LogicalType::BIGINT);
    rejects<std::invalid_argument>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, wrong_type); });
    auto unsafe_null = output; unsafe_null[0] = unsafe_null[0]->with_nullability(false);
    rejects<std::invalid_argument>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, unsafe_null); });
    auto conservative_null = output; conservative_null[1] = conservative_null[1]->with_nullability(true);
    check(std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, conservative_null)->output()[1]->nullable(),
        "logical output may conservatively widen scan nullability");
    rejects<c::UnsupportedScanPath>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, output,
        c::LogicalPlan::Expressions{output[0]}); });
    rejects<c::UnsupportedScanPath>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, output,
        std::nullopt, c::SortOrder::Ordering{std::make_shared<c::SortOrder>(output[0], c::SortDirection::ascending())}); });
    auto plan = std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, output);
    rejects<std::invalid_argument>([&] { plan->map_expressions([](const c::Expression::Ptr &) -> c::Expression::Ptr {
        return std::make_shared<c::Literal>(duckdb::Value::INTEGER(1));
    }); });
    scan->fail_schema = true;
    rejects<std::runtime_error>([&] { std::make_shared<c::DataSourceV2ScanRelation>(relation, scan, output); });
}
} // namespace
int main() {
    try { metadata_and_identity(); reported_statistics(); invalid_schemas_and_properties(); std::cout << "DataSourceV2 batch scan contracts passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
