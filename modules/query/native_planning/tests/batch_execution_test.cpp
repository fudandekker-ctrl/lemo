#include "gtest_runner.hpp"
#include "shared_worker_fixture.hpp"
#include "state_codec_contracts.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/worker/task_execution.hpp"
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
