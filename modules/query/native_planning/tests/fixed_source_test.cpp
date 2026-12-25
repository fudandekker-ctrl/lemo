#include "gtest_runner.hpp"
#include <unistd.h>
#include "../src/shared/fixed_source.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/plan/rdd.hpp"
#include "lemo/plan/fixed_statistics.hpp"
#include <cstdlib>
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/query.hpp"
#include <iostream>
#include <limits>

namespace {
using namespace lemo;
namespace p = physical;
namespace n = native_query_detail;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void source_error(Function function, const std::string &code) {
    try { function(); }
    catch (const NativeQueryPlanningError &error) {
        check(error.phase == "source_binding" && error.code == code, "fixed source error identity changed"); return;
    }
    throw std::runtime_error("expected fixed source error: " + code);
}
template<class Function> void range_error(Function function, const std::string &message) {
    try { function(); }
    catch (const p::InvalidPhysicalPlan &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "fixed footer error diagnostic changed"); return;
    }
    throw std::runtime_error("expected fixed footer error: " + message);
}
LogicalSchema columns() { return {{17, "key", {}, true}}; }
struct Temporary {
    std::filesystem::path path;
    bool success = false;
    Temporary() {
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-fixed-domain-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("cannot create fixed-domain fixture directory");
        path = pattern;
    }
    ~Temporary() {
        if (success) { std::error_code error; std::filesystem::remove_all(path, error); }
        else std::cerr << "fixed-domain fixture retained: " << path << '\n';
    }
};
void real_parquet_range_contract() {
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    const auto file = temporary.path / "groups.parquet";
    executor.query("COPY (SELECT i AS key FROM range(5000) t(i)) TO " + sql_string(file.string()) +
        " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    const auto table = discover_parquet_table({file, file});
    const auto &footer = table.file_row_groups.at(file.string());
    check(footer.size() >= 2, "real Parquet fixture lacks multiple row groups");
    const auto ranges = n::fixed_source_ranges(table, table.schema);
    check(ranges.size() == 2 && ranges[0].row_groups.size() == footer.size() &&
        ranges[1].row_groups.size() == footer.size(), "real footer conversion lost duplicate occurrences");
    for (size_t occurrence = 0; occurrence < ranges.size(); ++occurrence)
        for (size_t group = 0; group < footer.size(); ++group) {
            const auto &range = ranges[occurrence].row_groups[group];
            check(range.rows.begin == footer[group].row_start &&
                range.rows.end == footer[group].row_start + footer[group].rows &&
                range.compressed_bytes == footer[group].compressed_bytes,
                "source-domain conversion differs from the actual fixed footer");
        }
    const p::SourcePartitionDomain domain(ranges, false);
    const auto partitions = p::parquet_source_domain_partitions(domain, 1);
    p::validate_source_domain_partitions(domain, partitions);
    check(partitions.size() == 2 * footer.size(), "real row groups no longer enter the existing indivisible-group policy");
    p::FixedSource legacy; legacy.ranges = ranges;
    const auto old = p::parquet_source_partitions(legacy, 1);
    check(old.size() == partitions.size(), "real-footer old/new partition count differs");
    for (size_t i = 0; i < old.size(); ++i)
        check(old[i].id == partitions[i].id && old[i].slices.size() == 1 && partitions[i].slices.size() == 1 &&
            old[i].slices[0].range == partitions[i].slices[0].range &&
            old[i].slices[0].rows->begin == partitions[i].slices[0].rows->begin &&
            old[i].slices[0].rows->end == partitions[i].slices[0].rows->end,
            "real-footer old/new occurrence or SourceSlice coverage differs");
    const auto millis = temporary.path / "millis.parquet";
    const auto micros = temporary.path / "micros.parquet";
    const auto legacy_timestamp = temporary.path / "int96.parquet";
    executor.query("COPY (SELECT TIMESTAMP_MS '2020-01-01 12:00:00.123' AS ts) TO " +
        sql_string(millis.string()) + " (FORMAT PARQUET)");
    executor.query("COPY (SELECT TIMESTAMP '2020-01-01 12:00:00.123456' AS ts) TO " +
        sql_string(micros.string()) + " (FORMAT PARQUET)");
    executor.query("COPY (SELECT TIMESTAMP '2020-01-01 12:00:00.123456' AS ts) TO " +
        sql_string(legacy_timestamp.string()) + " (FORMAT PARQUET, WRITE_TIMESTAMP_AS_INT96 true)");
    const auto times = discover_parquet_table({millis, micros});
    check(times.schema == LogicalSchema{{1, "ts", {LogicalTypeId::Timestamp}, true}},
        "millisecond and microsecond Parquet timestamps must share the public microsecond type");
    bool rejected = false;
    try { (void)discover_parquet_table({legacy_timestamp}); }
    catch (const std::invalid_argument &error) {
        check(std::string(error.what()).find("unsupported Parquet type: STRUCT") != std::string::npos,
            "legacy Parquet failed outside the public type check");
        rejected = true;
    }
    check(rejected, "legacy INT96 was admitted as a public microsecond timestamp");

    // DECIMAL(39,2) values with unscaled integers 10^38 + 1 and 10^38 + 2.
    const auto fixtures = std::filesystem::path(__FILE__).parent_path() / "fixtures";
    for (const auto *file : {"decimal39.parquet", "decimal39_modern_only.parquet"}) {
        bool decimal_rejected = false;
        try { (void)discover_parquet_table({fixtures / file}); }
        catch (const std::exception &error) {
            check(std::string(error.what()).find("x: DECIMAL(39,2) exceeds the supported precision of 38") !=
                std::string::npos, "wide decimal did not reach the Parquet precision check");
            decimal_rejected = true;
        }
        check(decimal_rejected, "Parquet discovery reclassified an exact decimal as DOUBLE");
    }

    const auto exact = temporary.path / "decimal38.parquet";
    const auto approximate = temporary.path / "double.parquet";
    executor.query("COPY (SELECT '123456789012345678901234567890123456.78'::DECIMAL(38,2) AS x) TO " +
        sql_string(exact.string()) + " (FORMAT PARQUET)");
    executor.query("COPY (SELECT 1.5::DOUBLE AS x) TO " + sql_string(approximate.string()) + " (FORMAT PARQUET)");
    check(discover_parquet_table({exact}).schema == LogicalSchema{{1, "x", {LogicalTypeId::Decimal, 38, 2}, true}},
        "the public decimal precision limit must be inclusive and preserve scale");
    check(discover_parquet_table({approximate}).schema == LogicalSchema{{1, "x", {LogicalTypeId::Double}, true}},
        "a declared Parquet DOUBLE must remain supported");

    // Identical PLAIN INT64 payloads, with plain signed, modern UINT64 only,
    // and modern UINT64 plus its legacy ConvertedType.
    const auto signed_file = fixtures / "int64_signed.parquet";
    const auto unsigned_file = fixtures / "uint64_compatible.parquet";
    const auto modern_only = fixtures / "uint64_modern_only.parquet";
    const auto verify_values = [&](const std::filesystem::path &path, const char *type, const char *values) {
        executor.query(std::string("SELECT CASE WHEN min(typeof(x)) = '") + type +
            "' AND list(x::VARCHAR ORDER BY x) = " + values +
            " THEN 1 ELSE error('unexpected Parquet INT64 interpretation') END FROM read_parquet(" +
            sql_string(path.string()) + ")");
    };
    const char *signed_values = "['-9223372036854775808','-1','9223372036854775807']";
    verify_values(signed_file, "BIGINT", signed_values);
    const char *unsigned_values = "['9223372036854775807','9223372036854775808','18446744073709551615']";
    verify_values(unsigned_file, "UBIGINT", unsigned_values);
    verify_values(modern_only, "UBIGINT", unsigned_values);
    executor.query("SELECT CASE WHEN logical_type = 'IntType(bitWidth=' || chr(64) || ', isSigned=0)' AND "
        "converted_type IS NULL THEN 1 ELSE error('unexpected Parquet logical annotation: ' || "
        "coalesce(logical_type,'NULL')) END FROM parquet_schema(" + sql_string(modern_only.string()) +
        ") WHERE name = 'x'");
    check(discover_parquet_table({signed_file}).schema == LogicalSchema{{1, "x", {LogicalTypeId::BigInt}, true}},
        "unannotated signed Parquet INT64 must remain supported");
    check(discover_parquet_table({unsigned_file}).schema == LogicalSchema{{1, "x", {LogicalTypeId::UBigInt}, true}},
        "compatible unsigned Parquet INT64 must remain supported");
    check(discover_parquet_table({unsigned_file, modern_only}).schema ==
        LogicalSchema{{1, "x", {LogicalTypeId::UBigInt}, true}},
        "modern-only and compatible UINT64 must share the exact unsigned schema");
    const auto legacy_bounds = fixtures / "uint64_modern_legacy_stats.parquet";
    executor.query("SELECT CASE WHEN list(x::VARCHAR ORDER BY x) = ['9223372036854775807'] "
        "THEN 1 ELSE error('signed bounds pruned a UINT64 value') END FROM read_parquet(" +
        sql_string(legacy_bounds.string()) + ") WHERE x = 9223372036854775807::UBIGINT");
    bool conflict_rejected = false;
    try { (void)discover_parquet_table({fixtures / "uint64_conflicting_width.parquet"}); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find("Invalid Parquet 64-bit INTEGER annotation for column x") !=
            std::string::npos, "conflicting integer annotations did not reach the Parquet type check");
        conflict_rejected = true;
    }
    check(conflict_rejected, "a 32-bit modern annotation must not be read as UINT64");
    temporary.success = true;
}
void fixed_binding_contracts() {
    TableDefinition actual({"fixed.parquet"}, columns());
    actual.snapshot = SourceSnapshot{"table-uuid", 8, "hdfs://nn/metadata-8.json", 42};
    BoundRelation relation{5, "orders", "o", actual};
    // PG descriptors carry the schema/version, never the execution file list.
    relation.definition.files.clear();
    TableCatalog fixed{{"orders", actual}};
    check(&n::require_fixed_native_source(relation, fixed) == &fixed.at("orders"),
        "fixed binding borrows the already pinned catalog entry");
    source_error([&] { n::require_fixed_native_source(relation, {}); }, "unresolved_source");
    for (unsigned changed = 0; changed < 4; ++changed) {
        auto stale = fixed;
        auto &snapshot = *stale.at("orders").snapshot;
        if (changed == 0) snapshot.table_id += "-other";
        if (changed == 1) ++snapshot.catalog_revision;
        if (changed == 2) snapshot.metadata_uri += ".other";
        if (changed == 3) ++snapshot.snapshot_id;
        source_error([&] { n::require_fixed_native_source(relation, stale); }, "stale_source_snapshot");
    }
    auto changed_schema = fixed; changed_schema.at("orders").schema[0].id = 18;
    source_error([&] { n::require_fixed_native_source(relation, changed_schema); }, "stale_source_signature");
    auto missing_snapshot = fixed; missing_snapshot.at("orders").snapshot.reset();
    source_error([&] { n::require_fixed_native_source(relation, missing_snapshot); }, "stale_source_signature");
    auto metadata = fixed; metadata.at("orders").files.clear();
    check(&n::require_fixed_native_source(relation, metadata, true) == &metadata.at("orders"),
        "metadata analysis may retain a non-executable source descriptor");
    source_error([&] { n::require_fixed_native_source(relation, metadata, false); }, "unsupported_source");
    auto mixed = fixed; mixed.at("orders").object_uris = {"hdfs://nn/data.parquet"};
    source_error([&] { n::require_fixed_native_source(relation, mixed, true); }, "unsupported_source");
    auto empty = metadata; empty.at("orders").empty_source = true;
    check(n::require_fixed_native_source(relation, empty).empty_source, "typed empty is a valid fixed execution source");
    auto invalid_empty = fixed; invalid_empty.at("orders").empty_source = true;
    source_error([&] { n::require_fixed_native_source(relation, invalid_empty); }, "unsupported_source");
    // Matching neither resolves latest nor mutates the catalog/descriptor.
    check(fixed.at("orders").files == actual.files && relation.definition.files.empty(),
        "fixed metadata helper changed source ownership or descriptor content");
}
void fixed_range_facts() {
    TableDefinition table({"same.parquet", "same.parquet", "unknown.parquet"}, columns());
    TableStatistics stats; stats.rows = 25; stats.data_bytes = 15;
    table.file_statistics["same.parquet"] = stats;
    table.file_row_groups["same.parquet"] = {{0,10,6}, {10,10,6}, {20,5,3}};
    const auto ranges = n::fixed_source_ranges(table, columns());
    check(ranges.size() == 3 && ranges[0].location == "same.parquet" && ranges[1].location == "same.parquet" &&
        ranges[0].file_bytes == 15 && !ranges[2].file_bytes && ranges[0].row_groups.size() == 3 &&
        ranges[0].row_groups.back().rows.begin == 20 && ranges[0].row_groups.back().rows.end == 25 &&
        ranges[1].row_groups.back().compressed_bytes == 3,
        "range conversion changed repeated occurrences, stored bytes or actual row-group facts");
    const p::SourcePartitionDomain domain(ranges, false);
    const auto splits = p::parquet_source_domain_partitions(domain, 10);
    check(splits.size() == 5 && splits[0].slices[0].rows->end == 10 &&
        splits[1].slices[0].rows->end == 25 && splits[2].slices[0].range == 1 &&
        !splits.back().slices[0].rows,
        "real fixed footer facts no longer enter the original split policy");
    p::validate_source_domain_partitions(domain, splits);
    auto opaque = table; opaque.file_statistics["same.parquet"].rows_known = false;
    opaque.file_row_groups["same.parquet"][1].row_start = 999;
    check(n::fixed_source_ranges(opaque, columns())[0].row_groups.empty(),
        "unknown fixed row count cannot qualify optional row-group hints");
    auto collision_schema = columns(); collision_schema[0].name = "FiLe_RoW_NuMbEr";
    check(n::fixed_source_ranges(table, collision_schema)[0].row_groups.empty(),
        "real file_row_number column must retain whole-file fallback");
    for (unsigned changed = 0; changed < 3; ++changed) {
        auto invalid = table;
        if (changed == 0) invalid.file_row_groups["same.parquet"][1].row_start = 11;
        if (changed == 1) ++invalid.file_statistics["same.parquet"].rows;
        if (changed == 2) {
            invalid.file_row_groups["same.parquet"] = {{0, uint64_t(INT64_MAX), 1}, {uint64_t(INT64_MAX),1,1}};
            invalid.file_statistics["same.parquet"].rows = uint64_t(INT64_MAX) + 1;
        }
        range_error([&] { n::fixed_source_ranges(invalid, columns()); }, changed == 1 ? "fixed row count" : "gap/overlap or row overflow");
    }
    auto zero = table; zero.files = {"zero.parquet"}; zero.file_statistics.clear(); zero.file_row_groups.clear();
    TableStatistics zero_stats; zero_stats.rows = 0; zero_stats.data_bytes = 0;
    zero.file_statistics["zero.parquet"] = zero_stats; zero.file_row_groups["zero.parquet"] = {{0,0,0}};
    const auto zero_ranges = n::fixed_source_ranges(zero, columns());
    check(zero_ranges.size() == 1 && zero_ranges[0].file_bytes == 0 && zero_ranges[0].row_groups.empty(),
        "known zero bytes and zero-row files remain distinct from missing facts");
    auto empty = zero; empty.files.clear(); empty.empty_source = true;
    const auto empty_ranges = n::fixed_source_ranges(empty, columns());
    const p::SourcePartitionDomain empty_domain(empty_ranges, true);
    auto empty_split = p::fixed_source_domain_partitions(empty_domain);
    p::validate_source_domain_partitions(empty_domain, empty_split);
    check(empty_split.size() == 1 && empty_split.front().slices.empty(), "typed empty conversion invented an input occurrence");
    // Original total metadata budget is shared across repeated file occurrences.
    auto budget = table; budget.files = {"many.parquet", "many.parquet"};
    budget.file_statistics.clear(); budget.file_row_groups.clear();
    TableStatistics count; count.rows = 60000; budget.file_statistics["many.parquet"] = count;
    for (uint64_t i = 0; i < 60000; ++i) budget.file_row_groups["many.parquet"].push_back({i,1,1});
    const auto budget_ranges = n::fixed_source_ranges(budget, columns());
    check(budget_ranges[0].row_groups.size() == 60000 && budget_ranges[1].row_groups.empty(),
        "range extraction reset or expanded the original shared row-group metadata budget");
}
}

TEST(NativeFixedSourceContract, ManagedFootersRequireMatchingPinnedLocalFiles) {
    Temporary temporary;
    DuckDBExecutor db((temporary.path / "spill").string());
    const auto file = temporary.path / "managed.parquet";
    db.query("COPY (SELECT i%7 AS k FROM range(4096) t(i)) TO " + sql_string(file.string()) +
             " (FORMAT PARQUET, ROW_GROUP_SIZE 2048, FIELD_IDS {k:37})");
    TableDefinition source({file}, {{37, "k", {LogicalTypeId::BigInt}, true}});
    source.snapshot = SourceSnapshot{"table", 1, "metadata", 17};
    auto &stats = source.file_statistics[file.string()];
    stats.rows_known = false;
    stats.data_bytes = std::filesystem::file_size(file);
    const auto probe = [&](TableDefinition input, uint64_t target = 1) {
        TableCatalog tables{{"source", std::move(input)}};
        collect_managed_row_groups(tables, target, {});
        return tables.at("source");
    };
    const auto result = probe(source);
    ASSERT_EQ(result.file_row_groups.at(file.string()).size(), 2u);
    EXPECT_EQ(result.file_statistics.at(file.string()).rows, 4096u);
    EXPECT_TRUE(result.file_statistics.at(file.string()).rows_known);
    EXPECT_TRUE(result.file_statistics.at(file.string()).columns.empty());
    EXPECT_FALSE(result.statistics);
    EXPECT_TRUE(probe(source, stats.data_bytes).file_row_groups.empty());
    auto invalid = source;
    ++invalid.schema.front().id;
    EXPECT_TRUE(probe(invalid).file_row_groups.empty());
    invalid = source;
    invalid.selected_file_rows = 4095;
    EXPECT_TRUE(probe(invalid).file_row_groups.empty());
    invalid = source;
    ++invalid.file_statistics.at(file.string()).data_bytes;
    EXPECT_FALSE(probe(invalid).file_statistics.at(file.string()).rows_known);
    invalid = source;
    invalid.file_statistics.at(file.string()).rows_known = true;
    invalid.file_statistics.at(file.string()).rows = 3;
    EXPECT_TRUE(probe(invalid).file_row_groups.empty());
    invalid = source;
    invalid.snapshot.reset();
    EXPECT_TRUE(probe(invalid).file_row_groups.empty());
    invalid = source;
    invalid.object_uris = {"s3://bucket/file.parquet"};
    EXPECT_TRUE(probe(invalid).file_row_groups.empty());
    TableCatalog tables{{"source", source}};
    CancellationSource stop;
    stop.cancel();
    EXPECT_THROW(collect_managed_row_groups(tables, 1, CancellationContext{}.with(stop.token())), Cancelled);
    EXPECT_TRUE(tables.at("source").file_row_groups.empty());
    unsigned checks = 0;
    EXPECT_THROW(collect_managed_row_groups(tables, 1, [&] {
        if (++checks == 3) throw Cancelled();
    }), Cancelled);
    EXPECT_TRUE(tables.at("source").file_row_groups.empty());
    // Failed attempts count against the same budget as a successful footer.
    for (size_t n = 0; n < 64; ++n) {
        const auto absent = temporary.path / std::to_string(n);
        source.files.insert(source.files.begin(), absent);
        source.file_statistics[absent.string()] = stats;
    }
    EXPECT_TRUE(probe(source).file_row_groups.empty());
    source.files.erase(source.files.begin());
    EXPECT_EQ(probe(source).file_row_groups.size(), 1u);
    temporary.success = true;
}

TEST(NativeFixedSourceContract, FixedBindingContracts) {
    fixed_binding_contracts();
}

TEST(NativeFixedSourceContract, FileRollupPreservesOccurrencesAndIndependentUnknowns) {
    TableDefinition table;
    EXPECT_FALSE(rollup_fixed_files(table).rows);
    EXPECT_FALSE(rollup_fixed_files(table).stored_bytes);
    table.object_uris = {"s3://b/a", "s3://b/b", "s3://b/a"};
    table.file_statistics["s3://b/a"] = TableStatistics{3, 10};
    table.file_statistics["s3://b/pruned"] = TableStatistics{99, 99};
    table.statistics = TableStatistics{6, 23};
    EXPECT_FALSE(fixed_file_statistics(table, 1).facts);
    EXPECT_FALSE(fixed_file_statistics(table, 3).facts);
    EXPECT_FALSE(rollup_fixed_files(table).rows);
    EXPECT_FALSE(rollup_fixed_files(table).stored_bytes);
    auto &b = table.file_statistics["s3://b/b"];
    b = TableStatistics{0, 3};
    EXPECT_EQ(fixed_file_statistics(table, 1).summary.rows, 0u);
    EXPECT_EQ(rollup_fixed_files(table).rows, 6u);
    EXPECT_EQ(rollup_fixed_files(table).stored_bytes, 23u);
    b.rows_known = false;
    EXPECT_FALSE(rollup_fixed_files(table).rows);
    EXPECT_EQ(rollup_fixed_files(table).stored_bytes, 23u);
    b.rows_known = true;
    b.data_bytes = UINT64_MAX;
    EXPECT_EQ(rollup_fixed_files(table).rows, 6u);
    EXPECT_FALSE(rollup_fixed_files(table).stored_bytes);
}

TEST(NativeFixedSourceContract, FixedRangeFacts) {
    fixed_range_facts();
}

TEST(NativeFixedSourceContract, RealParquetRangeContract) {
    real_parquet_range_contract();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
