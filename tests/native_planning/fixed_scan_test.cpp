#include <unistd.h>
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/catalyst/connector/read/supports_report_statistics.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include <limits>
#include <cstdlib>
#include <iostream>

namespace {
using namespace cspark;
namespace c = catalyst;
namespace p = physical;
namespace v = execution::datasources::v2;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected fixed scan error"); return;
    }
    throw std::runtime_error("expected fixed scan failure: " + message);
}
template<class Function> void source_error(Function function, const std::string &code) {
    try { function(); }
    catch (const NativeQueryPlanningError &error) {
        check(error.phase == "source_binding" && error.code == code, "fixed scan changed source error identity"); return;
    }
    throw std::runtime_error("expected fixed source failure: " + code);
}
struct Temporary {
    std::filesystem::path path;
    bool success = false;
    Temporary() {
        auto pattern = (std::filesystem::temp_directory_path() / "cspark-fixed-scan-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("cannot create fixed scan fixture directory");
        path = pattern;
    }
    ~Temporary() {
        if (success) { std::error_code error; std::filesystem::remove_all(path, error); }
        else std::cerr << "fixed scan fixture retained: " << path << '\n';
    }
};
BoundRelation descriptor(const TableDefinition &table) {
    BoundRelation result{9, "orders", "o", table};
    result.definition.files.clear(); result.definition.object_uris.clear();
    result.definition.file_statistics.clear(); result.definition.file_row_groups.clear();
    return result;
}
std::shared_ptr<const NativeFixedInputPartition> fixed_partition(const c::InputPartition::Ptr &partition) {
    auto result = std::dynamic_pointer_cast<const NativeFixedInputPartition>(partition);
    check(bool(result), "fixed batch did not publish its typed native partition"); return result;
}
std::shared_ptr<v::BatchScanExec> physical_scan(const std::shared_ptr<NativeQueryTable> &table) {
    auto scan = table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
    execution::SparkPlan::Attributes output;
    for (const auto &field : scan->read_schema().fields)
        output.push_back(std::make_shared<c::AttributeReference>(field.name, field.data_type, field.nullable, field.metadata));
    return std::make_shared<v::BatchScanExec>(std::move(output), scan, execution::SparkPlan::Expressions{},
        std::optional<c::SortOrder::Ordering>{}, table);
}
TableDefinition synthetic_table() {
    TableDefinition table({"never-opened.parquet"}, {{23,"key",{},false}, {71,"optional",{TypeKind::Varchar},true}});
    table.snapshot = SourceSnapshot{"uuid", 3, "hdfs://nn/metadata-3.json", 42};
    return table;
}
void real_catalog_and_lifetimes() {
    Temporary temporary;
    const auto first = temporary.path / "first.parquet", second = temporary.path / "second.parquet";
    TableDefinition actual;
    {
        DuckDBExecutor metadata((temporary.path / "metadata-spill").string());
        for (const auto &file : {first, second})
            metadata.query("COPY (SELECT i AS key, CASE WHEN i%3=0 THEN NULL ELSE i::VARCHAR END AS optional FROM range(5000) t(i)) TO " +
                sql_string(file.string()) + " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
        actual = discover_parquet_table({first, second, first});
    }
    actual.snapshot = SourceSnapshot{"uuid", 3, "hdfs://nn/metadata-3.json", 42};
    const auto relation = descriptor(actual);
    auto calls = std::make_shared<unsigned>(0);
    p::SourceDomainSplitProvider split = [calls](p::SourcePartitionDomain domain) {
        ++*calls; return p::parquet_source_domain_partitions(domain, 1);
    };
    TableCatalog original{{"orders", actual}};
    auto provider = make_native_fixed_read_builder(original, split);
    auto table = std::make_shared<NativeQueryTable>(relation, provider);
    check(table->capabilities().count(c::TableCapability::BATCH_READ) == 1, "real provider did not install batch capability");
    auto one = table->new_scan_builder(c::CaseInsensitiveStringMap({{"PaTh","ignored://override"}}));
    auto two = table->new_scan_builder(c::CaseInsensitiveStringMap());
    check(one.get() != two.get(), "duplicate occurrences reused a builder");
    original.clear(); actual.files.clear(); actual.schema.clear();
    // A fixed metadata provider must neither hold a connection nor open files.
    // Remove the original files after the real footer facts have been pinned.
    std::filesystem::remove_all(temporary.path);
    auto scan_one = one->build(), scan_two = two->build();
    check(scan_one.get() != scan_two.get() && *calls == 0, "scan build selected partitions or merged occurrences");
    const auto schema = scan_one->read_schema();
    check(schema.fields.size() == 2 && schema.fields[0].name == "key" && schema.fields[0].data_type == duckdb::LogicalType::BIGINT &&
        schema.fields[1].name == "optional" && schema.fields[1].data_type == duckdb::LogicalType::VARCHAR && schema.fields[1].nullable,
        "fixed scan changed typed output metadata");
    auto batch = scan_one->to_batch();
    check(batch == scan_one->to_batch() && *calls == 0, "to_batch changed identity or split eagerly");
    auto partitions = batch->plan_input_partitions();
    auto retained = fixed_partition(partitions.front());
    auto owner = retained->input();
    check(owner->table_name() == "orders" && owner->definition().files.size() == 3 && owner->ranges().size() == 3 &&
        owner->ranges()[0].location == owner->ranges()[2].location && owner->definition().snapshot->snapshot_id == 42 &&
        owner->definition().schema[0].id == relation.definition.schema[0].id,
        "fixed input lost original catalog facts, field IDs or repeated occurrences");
    p::validate_source_domain_partitions({owner->ranges(), false}, [&] {
        std::vector<p::PhysicalSourcePartition> result;
        for (const auto &part : partitions) {
            auto typed = fixed_partition(part);
            check(typed->input() == owner && typed->preferred_locations().empty(), "partitions lost shared input ownership");
            result.push_back(typed->partition());
        }
        return result;
    }());
    check(partitions.size() == owner->ranges()[0].row_groups.size() * 3 && partitions.size() >= 6 && *calls == 1,
        "real two-file/repeated-occurrence row-group split differs from fixed policy");
    auto other = scan_two->to_batch()->plan_input_partitions();
    check(other.front() != partitions.front() && *calls == 2, "duplicate occurrence incorrectly reused a Batch partition attempt");
    std::weak_ptr<const NativeFixedInput> lifetime = retained->input();
    other.clear(); one.reset(); two.reset(); scan_one.reset(); scan_two.reset(); batch.reset(); table.reset(); provider = {};
    partitions.clear();
    check(!lifetime.expired() && retained->input()->definition().files.front() == first,
        "InputPartition did not retain its immutable fixed input after provider/Scan release");
    retained.reset();
    check(!lifetime.expired(), "explicit input owner unexpectedly lost its lifetime");
    owner.reset();
    check(lifetime.expired(), "released input left an unowned fixed descriptor alive");
    temporary.success = true;
}
std::shared_ptr<c::DataSourceV2ScanRelation> statistics_scan(TableDefinition actual,
        std::shared_ptr<unsigned> splits = std::make_shared<unsigned>(0)) {
    auto relation = descriptor(actual);
    auto provider = make_native_fixed_read_builder({{"orders", actual}}, [splits](p::SourcePartitionDomain domain) {
        ++*splits; return p::fixed_source_domain_partitions(domain);
    });
    auto table = std::make_shared<NativeQueryTable>(relation, provider);
    auto scan = table->new_scan_builder(c::CaseInsensitiveStringMap())->build();
    auto logical = c::DataSourceV2Relation::create(table);
    return std::make_shared<c::DataSourceV2ScanRelation>(logical, scan, logical->output());
}
void fixed_statistics_and_cbo() {
    auto actual = synthetic_table();
    TableStatistics facts; facts.rows = 41; facts.data_bytes = 987654;
    actual.statistics = facts;
    auto splits = std::make_shared<unsigned>(0);
    auto scan = statistics_scan(actual, splits);
    // The actual native Scan reports its fixed whole-source snapshot, not the
    // caller's subsequently mutated catalog or a partition's local row count.
    actual.statistics->rows = 999;
    auto reporter = std::dynamic_pointer_cast<const c::SupportsReportStatistics>(scan->scan());
    check(reporter && reporter->estimate_statistics().num_rows == std::optional<int64_t>(41) &&
        !reporter->estimate_statistics().size_in_bytes && *splits == 0,
        "fixed reporter must retain immutable rows without reusing stored bytes or splitting");
    c::StatisticsOptions options; options.cbo_enabled = true; options.default_size_in_bytes = 321;
    auto stats = scan->stats(options);
    check(stats.row_count == std::optional<c::BigInt>(41) && stats.size_in_bytes == c::BigInt(321) &&
        stats.attribute_stats.size() == 0 && !stats.is_runtime, "fixed scan statistics must reach real Catalyst leaf");
    auto clone = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(scan->clone());
    check(clone && clone->scan() == scan->scan() && clone->output() == scan->output() &&
        clone->stats(options).row_count == std::optional<c::BigInt>(41), "fixed scan clone lost source/output statistics identity");
    auto changed_options = options; changed_options.default_size_in_bytes = 654;
    check(scan->stats(changed_options).size_in_bytes == c::BigInt(321), "fixed stats cache must keep first options");
    scan->invalidate_stats_cache();
    check(scan->stats(changed_options).size_in_bytes == c::BigInt(654), "fixed stats invalidation must refresh default bytes");
    for (unsigned variant = 0; variant < 5; ++variant) {
        auto source = synthetic_table(); source.statistics = facts;
        if (variant == 0) source.statistics.reset();
        if (variant == 1) source.statistics->rows_known = false;
        if (variant == 2) source.statistics->rows = uint64_t(std::numeric_limits<int64_t>::max()) + 1;
        if (variant == 3) source.statistics->rows = 0;
        if (variant == 4) source.statistics->rows = std::numeric_limits<int64_t>::max();
        const auto value = statistics_scan(source)->compute_stats(options);
        check(value.size_in_bytes == c::BigInt(321), "stored bytes must never become Catalyst logical bytes");
        if (variant < 3) check(!value.row_count, "missing/unknown/overflow rows must stay unknown");
        else check(value.row_count == std::optional<c::BigInt>(c::BigInt(source.statistics->rows)),
            "zero and maximum representable rows must retain exact values");
    }
    auto left_source = synthetic_table(); left_source.statistics = facts;
    auto middle_source = left_source; middle_source.statistics->rows = 3;
    auto right_source = left_source; right_source.statistics->rows = 7;
    auto left = statistics_scan(left_source), middle = statistics_scan(middle_source), right = statistics_scan(right_source);
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    auto first_condition = compiler.bind_equality(std::make_shared<c::EqualTo>(left->output()[0], middle->output()[0]));
    auto second_condition = compiler.bind_equality(std::make_shared<c::EqualTo>(middle->output()[0], right->output()[0]));
    auto inner = std::make_shared<c::Join>(left, middle, std::make_shared<c::Inner>(), first_condition, c::JoinHint::NONE);
    auto original = std::make_shared<c::Join>(inner, right, std::make_shared<c::Inner>(), second_condition, c::JoinHint::NONE);
    unsigned searches = 0;
    c::CostBasedJoinReorderOptions cbo; cbo.join_reorder_enabled = true; cbo.star_schema.statistics = options;
    cbo.debug_log = [&](const std::string &) { ++searches; };
    auto optimized = c::CostBasedJoinReorder(cbo).apply(original);
    check(searches == 1 && optimized->output() == original->output(),
        "three real fixed Scan LPs must enter original CBO search and preserve ordered output identity");
    unsigned leaves = 0;
    optimized->foreach([&](const c::LogicalPlan::Ptr &node) {
        if (auto leaf = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(node)) {
            ++leaves;
            check(leaf->scan() == left->scan() || leaf->scan() == middle->scan() || leaf->scan() == right->scan(),
                "CBO must retain the actual fixed scan objects");
        }
    });
    check(leaves == 3, "CBO lost or duplicated a fixed source occurrence");
    right_source.statistics->rows_known = false;
    auto unknown = statistics_scan(right_source);
    auto unknown_condition = compiler.bind_equality(std::make_shared<c::EqualTo>(middle->output()[0], unknown->output()[0]));
    auto conservative = std::make_shared<c::Join>(inner, unknown, std::make_shared<c::Inner>(), unknown_condition, c::JoinHint::NONE);
    searches = 0;
    auto unchanged = c::CostBasedJoinReorder(cbo).apply(conservative);
    check(searches == 0 && unchanged->fast_equals(*conservative), "unknown real scan rows must conservatively disable CBO search");
    check(*splits == 0, "statistics and CBO must not materialize source partitions");
}
void fixed_validation() {
    const auto actual = synthetic_table(); const auto relation = descriptor(actual);
    auto calls = std::make_shared<unsigned>(0);
    auto split = [calls](p::SourcePartitionDomain domain) { ++*calls; return p::fixed_source_domain_partitions(domain); };
    source_error([&] { make_native_fixed_read_builder({})(relation, c::CaseInsensitiveStringMap()); }, "unresolved_source");
    for (unsigned field = 0; field < 4; ++field) {
        auto wrong = actual;
        if (field == 0) wrong.snapshot->table_id += "-other";
        if (field == 1) ++wrong.snapshot->catalog_revision;
        if (field == 2) wrong.snapshot->metadata_uri += ".other";
        if (field == 3) ++wrong.snapshot->snapshot_id;
        source_error([&] { make_native_fixed_read_builder({{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_snapshot");
    }
    auto wrong = actual; wrong.schema[0].id = 99;
    source_error([&] { make_native_fixed_read_builder({{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_signature");
    wrong = actual; wrong.snapshot.reset();
    source_error([&] { make_native_fixed_read_builder({{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "stale_source_signature");
    wrong = actual; wrong.files.clear();
    source_error([&] { make_native_fixed_read_builder({{"orders", wrong}}, split)(relation, c::CaseInsensitiveStringMap()); }, "unsupported_source");
    check(*calls == 0, "invalid snapshot/schema/source reached the split policy");
    rejects([&] { make_native_fixed_read_builder({{"orders", actual}}, {}); }, "split provider");
    wrong = actual; wrong.empty_source = true;
    source_error([&] { make_native_fixed_read_builder({{"orders", wrong}})(relation, c::CaseInsensitiveStringMap()); }, "unsupported_source");
}
void empty_and_retry() {
    auto actual = synthetic_table(); const auto relation = descriptor(actual);
    auto empty = actual; empty.files.clear(); empty.empty_source = true;
    auto empty_table = std::make_shared<NativeQueryTable>(relation, make_native_fixed_read_builder({{"orders", empty}}));
    auto empty_scan = physical_scan(empty_table);
    const auto &parts = empty_scan->input_partitions();
    check(parts.size() == 1 && fixed_partition(parts[0])->partition().slices.empty() &&
        fixed_partition(parts[0])->input()->ranges().empty() && empty_scan->output().size() == 2 &&
        !empty_scan->output()[0]->nullable(), "typed empty source changed its one-partition/output contract");
    auto count = std::make_shared<unsigned>(0);
    p::SourceDomainSplitProvider split = [count](p::SourcePartitionDomain domain) {
        ++*count;
        if (*count == 1) throw std::runtime_error("policy actual failure");
        if (*count == 2) return std::vector<p::PhysicalSourcePartition>{}; // missing complete coverage
        if (*count == 3) return std::vector<p::PhysicalSourcePartition>{{0, {{0, {}}}}, {1, {{0, {}}}}};
        return p::fixed_source_domain_partitions(domain);
    };
    auto table = std::make_shared<NativeQueryTable>(relation, make_native_fixed_read_builder({{"orders", actual}}, split));
    auto scan = physical_scan(table);
    rejects([&] { scan->input_partitions(); }, "policy actual failure");
    rejects([&] { scan->input_partitions(); }, "source partition count");
    rejects([&] { scan->input_partitions(); }, "whole exactly once");
    check(scan->input_partitions().size() == 1 && *count == 4, "failed attempts published partial input or suppressed retry");
    const auto first = scan->input_partitions().front();
    check(scan->input_partitions().front() == first && *count == 4, "execution owner did not cache the successful partition identity");
    actual.file_statistics["never-opened.parquet"].rows = 20;
    actual.file_row_groups["never-opened.parquet"] = {{0,10,5}, {10,10,5}};
    for (unsigned failure = 0; failure < 3; ++failure) {
        auto invalid = [failure](p::SourcePartitionDomain) {
            std::vector<p::PhysicalSourcePartition> result{{0, {{0, p::ReadRange{0, 10}}}}};
            if (failure == 1) result.push_back({1, {{0, p::ReadRange{0, 10}}}});
            if (failure == 2) result.push_back({1, {{0, p::ReadRange{10, 15}}}});
            return result;
        };
        auto invalid_table = std::make_shared<NativeQueryTable>(relation, make_native_fixed_read_builder({{"orders", actual}}, invalid));
        const auto message = failure == 0 ? "missing tail" : failure == 1 ? "gap or overlap" : "fixed row group";
        rejects([&] { physical_scan(invalid_table)->input_partitions(); }, message);
    }
}
}
int main() {
    try {
        real_catalog_and_lifetimes(); fixed_statistics_and_cbo(); fixed_validation(); empty_and_retry();
        std::cout << "native fixed scan contracts passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
