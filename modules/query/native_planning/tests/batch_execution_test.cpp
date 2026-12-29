#include "gtest_runner.hpp"
#include "shared_worker_fixture.hpp"
#include "state_codec_contracts.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/worker/task_execution.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/common/environment.hpp"
#include <cstdlib>
#include <optional>
#include <set>
#include <duckdb/main/appender.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include "validation_view_contracts.hpp"

namespace {
using namespace lemo;

void check(bool value, const std::string &message) {
    if (!value) throw std::runtime_error(message);
}

#include "range_batch_contracts.hpp"
#include "shared_region_contracts.hpp"

namespace codec = lemo::test::state_codec_contracts;

class NativeFileReads : public ::testing::TestWithParam<codec::InputKind> {};

TEST_P(NativeFileReads, RejectsCorruptPagesAndMetadataWithoutPoisoningLaterReads) {
    lemo::test::FixtureDirectory root("lemo-native-file-read-");
    codec::file_read_error_contracts(root.path, GetParam());
    root.remove();
}

INSTANTIATE_TEST_SUITE_P(Boundary, NativeFileReads,
    ::testing::Values(codec::InputKind::CountState, codec::InputKind::HugeInt,
                      codec::InputKind::UHugeInt, codec::InputKind::NestedStruct),
    [](const ::testing::TestParamInfo<codec::InputKind> &info) {
        switch (info.param) {
        case codec::InputKind::CountState: return "CountState";
        case codec::InputKind::HugeInt: return "HugeInt";
        case codec::InputKind::UHugeInt: return "UHugeInt";
        case codec::InputKind::NestedStruct: return "NestedStruct";
        }
        throw std::logic_error("unknown native file input");
    });

TEST(NativeBatchExecution, FilterProjectionPreservesLeadingPrivateColumn) {
    lemo::test::FixtureDirectory root("lemo-private-first-");
    codec::filter_projection_contracts(root.path, true);
    root.remove();
}

TEST(NativeBatchExecution, FilterProjectionPreservesTrailingPrivateColumn) {
    lemo::test::FixtureDirectory root("lemo-private-last-");
    codec::filter_projection_contracts(root.path, false);
    root.remove();
}

TEST(NativeBatchExecution, RangeOrderingAcrossVectorRepresentations) {
    lemo::test::FixtureDirectory root("lemo-range-order-");
    {
        DuckDBExecutor executor((root.path / "spill").string());
        verify_range_batch_contracts(executor);
    }
    root.remove();
}

TEST(NativeBatchExecution, SampledRangeMatchesNativeComparisonAndRejectsInvalidBounds) {
    lemo::test::FixtureDirectory root("lemo-range-bounds-");
    {
        DuckDBExecutor executor((root.path / "spill").string());
        verify_sampled_range_batch_contracts(executor);
    }
    root.remove();
}

TEST(NativeBatchExecution, SamplingPreservesWeightsAndPartitionDomain) { verify_sampled_range_phases(); }

TEST(NativeBatchExecution, CompositeHashMatchesDuckDBAcrossShuffleWriters) {
    namespace fs = std::filesystem;
    test::FixtureDirectory root("lemo-hash-writers-");
    const auto input = root.path / "input.parquet";
    const std::string rows =
        "SELECT i AS id, CASE WHEN i%7=0 THEN NULL ELSE (i%31-15)::DECIMAL(38,9) END AS amount,"
        " CASE WHEN i%11=0 THEN NULL WHEN i%2=0 THEN '甲' ELSE '' END AS label,"
        " CASE WHEN i%3=0 THEN NULL ELSE '18446744073709551615'::UBIGINT END AS wide"
        " FROM range(4103) t(i)";
    const TableDefinition source({input}, {{1,"id",{},false}, {2,"amount",{LogicalTypeId::Decimal,38,9},true},
        {3,"label",{LogicalTypeId::Varchar},true}, {4,"wide",{LogicalTypeId::UBigInt},true}});
    {
        DuckDBExecutor seed((root.path/"seed").string());
        seed.query("COPY (" + rows + ") TO " + sql_string(input.string()) + " (FORMAT PARQUET)");
    }
    const auto fragment = test::fixed_task_fragment(test::scan_query_fixture("src", source), {{"src",source}});
    // Keep each configuration local to its executor's lifetime.
    struct Setting {
        const char *name;
        std::optional<std::string> original;
        Setting(const char *key, const char *value) : name(key) {
            if (const auto *old = get_environment(name)) original = old;
            check(setenv(name, value, 1) == 0, "cannot set Shuffle test configuration");
        }
        ~Setting() {
            if (original) setenv(name, original->c_str(), 1);
            else unsetenv(name);
        }
    };
    for (const std::string mode : {"writer", "copy", "storage"}) {
        SCOPED_TRACE(mode);
        Setting copy("LEMO_WORKER_SHUFFLE_NATIVE_COPY_ENABLED", mode=="copy" ? "1" : "0");
        Setting storage("LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED", mode=="storage" ? "1" : "0");
        Setting disk("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES", "9223372036854775807");
        DuckDBExecutor executor((root.path/(mode+"-spill")).string());
        TaskSpec task;
        task.identity = {"hash-"+mode,0,0,0};
        task.native_fragment = fragment;
        task.inputs = {{input,fs::file_size(input)}};
        task.input_ports = {{fragment.sources.at(0).port,{0}}};
        task.output_ports = {{0,OutputLayout::Hash,7,0,0,{2,3,4}}};
        task.output_directory = root.path / mode;
        task.sparse_shuffle = true;
        execute_task(task, &executor, PartitionWriteMode::Immediate);
        const auto manifest = read_result_manifest(task.output_directory / "manifest.txt");
        ASSERT_EQ(manifest.outputs.size(), 7u);
        std::set<uint32_t> seen;
        for (const auto &file : manifest.outputs) {
            ASSERT_LT(file.partition, 7u);
            ASSERT_TRUE(seen.insert(file.partition).second);
            const auto expected = "SELECT * FROM (" + rows + ") WHERE hash(amount,label,wide)%7=" +
                                  std::to_string(file.partition);
            ASSERT_EQ(file.rows, executor.query(expected).rows);
            if (!file.rows) continue;
            const auto path = sql_string(file.path.string());
            const bool native = mode == "storage";
            ASSERT_EQ(file.format, native ? ShuffleFormat::DuckDB : ShuffleFormat::Parquet);
            if (native) executor.query("ATTACH " + path + " AS bucket (READ_ONLY)");
            const auto actual = native ? "bucket.payload" : "read_parquet(" + path + ")";
            EXPECT_EQ(executor.query("SELECT * FROM " + actual).rows, file.rows);
            EXPECT_EQ(executor.query(expected + " EXCEPT ALL SELECT * FROM " + actual).rows, 0u);
            if (native) executor.query("DETACH bucket");
        }
    }
    root.remove();
}

TEST(NativeBatchExecution, SharedRegionsValidateBindingsAndPublishAllPortsTogether) {
    lemo::test::FixtureDirectory root("lemo-shared-region-");
    verify_shared_region_execution(root.path);
    root.remove();
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
