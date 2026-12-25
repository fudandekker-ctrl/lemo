#include "gtest_runner.hpp"
#include "../src/native_exchange_statistics.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"

namespace {
TEST(NativeAQEControllerContract, ZeroMapsAndEmptyPartitionsHaveDifferentPublications) {
    using namespace lemo;
    using native_aqe_detail::exchange_statistics;
    StageStatistics source{"q", std::string(64, 'e'), 1, {}, {}};
    const auto zero = exchange_statistics(source, 4, {0, 2}, 17);
    EXPECT_EQ(zero.runtime.rows, 0);
    EXPECT_EQ(zero.runtime.bytes, 0);
    EXPECT_FALSE(zero.map_stats.value());
    EXPECT_THROW(exchange_statistics(source, 4, {1, 2}, 17), std::invalid_argument);
    source.port_partitions[{4, 0}] = {0, 0};
    EXPECT_THROW(exchange_statistics(source, 4, {0, 2}, 17), std::invalid_argument);
    source.selected.push_back({"q", 1, 0, 1});
    EXPECT_THROW(exchange_statistics(source, 4, {1, 2}, 17), std::invalid_argument);
    source.port_partitions[{4, 1}] = {0, 0};
    const auto empty = exchange_statistics(source, 4, {1, 2}, 17);
    ASSERT_TRUE(empty.map_stats.value());
    EXPECT_EQ(empty.map_stats.value()->shuffle_id(), 17);
    EXPECT_EQ(empty.map_stats.value()->bytes_by_partition_id(), (std::vector<uint64_t>{0, 0}));
    EXPECT_EQ(empty.runtime.rows, 0);
    EXPECT_EQ(empty.runtime.bytes, 0);
}

TEST(NativeAQEControllerContract, ExchangeTotalsPreservePortIdentityAndWideCounts) {
    using namespace lemo;
    StageStatistics source{"q", std::string(64, 'e'), 1, {{"q", 1, 0, 1}}, {}};
    source.port_partitions[{0, 0}] = {0, 81};
    source.port_partitions[{2, 0}] = {UINT64_MAX, 11};
    source.port_partitions[{2, 1}] = {4, UINT64_MAX};
    const auto stats = native_aqe_detail::exchange_statistics(source, 2, {1, 2}, 9);
    EXPECT_EQ(stats.runtime.rows, catalyst::BigInt(UINT64_MAX) + 4);
    EXPECT_EQ(stats.runtime.bytes, catalyst::BigInt(UINT64_MAX) + 11);
    ASSERT_TRUE(stats.map_stats.value());
    EXPECT_EQ(stats.map_stats.value()->bytes_by_partition_id(), (std::vector<uint64_t>{11, UINT64_MAX}));
    const auto broadcast = native_aqe_detail::exchange_statistics(source, 0, {1, 1}, {});
    EXPECT_FALSE(broadcast.map_stats.value());
    EXPECT_EQ(broadcast.runtime.rows, 0);
    EXPECT_EQ(broadcast.runtime.bytes, 81);
    EXPECT_THROW(native_aqe_detail::exchange_statistics(source, 2, {1, 1}, 9), std::invalid_argument);
    EXPECT_THROW(native_aqe_detail::exchange_statistics(source, 1, {1, 2}, 9), std::invalid_argument);
}

TEST(NativeAQEControllerContract, RuntimeColumnsAreOptionalAndBoundToOutputIdentityAndType) {
    using namespace lemo;
    namespace c = lemo::catalyst;
    execution::PlanningHeapHost heap;
    heap.invoke([](execution::PlanningOwnerAccess &access) {
        const auto key = c::NodeFactory<c::AttributeReference>::make(access, "k", duckdb::LogicalType::BIGINT);
        const auto other = c::NodeFactory<c::AttributeReference>::make(access, "k", duckdb::LogicalType::BIGINT);
        native_aqe_detail::RuntimeStatistics runtime{81, 4};
        const auto empty = runtime.project({key});
        EXPECT_TRUE(empty.is_runtime);
        EXPECT_EQ(empty.size_in_bytes, 81);
        EXPECT_EQ(empty.row_count, c::BigInt(4));
        EXPECT_EQ(empty.attribute_stats.size(), 0u);
        c::ColumnStat column;
        column.null_count = 0;
        runtime.columns.emplace(key->expr_id(), native_aqe_detail::RuntimeStatistics::Column{
            c::qualify_native(key->data_type()), c::qualify_native(column)});
        const auto actual = runtime.project({other, key});
        ASSERT_EQ(actual.attribute_stats.size(), 1u);
        const auto received = actual.attribute_stats.get(*key);
        ASSERT_TRUE(received);
        EXPECT_EQ(received->null_count, c::BigInt(0));
        EXPECT_FALSE(received->distinct_count);
        EXPECT_FALSE(actual.attribute_stats.contains(*other));
        EXPECT_EQ(runtime.project({key->with_data_type(duckdb::LogicalType::INTEGER)}).attribute_stats.size(), 0u);
    });
}

TEST(NativeAQEControllerContract, LoweringProofAndOwnerBindOneSharedStageSequence) {
    using namespace lemo;
    PlanStage stage;
    stage.id = 1;
    stage.native_fragment = test::native_dependency_fragment(1);
    PlanTask task;
    PlanInput empty;
    empty.empty = true;
    task.inputs = {empty};
    task.input_ports = {{stage.native_fragment->sources.front().port, {0}, PartitionReadKind::Source, 0}};
    task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
    stage.tasks = {task};
    ExecutionPlan plan;
    plan.partition_count = 1;
    plan.result_stage = 1;
    plan.stages = {stage};
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto snapshot = make_plan_snapshot_from_validation(plan, "controller-original", proof);
    const auto copy = make_plan_snapshot(plan, "controller-copy");
    auto changed = plan;
    changed.result_stage = 2;
    changed.stages.front().id = 2;
    const auto other = make_plan_snapshot(changed, "controller-other");
    execution::PlanningHeapHost heap;
    std::shared_ptr<const NativeAQEControllerContext> controller;
    heap.invoke([&](execution::PlanningOwnerAccess &access) {
        EXPECT_THROW(NativeAQEControllerContext::create(access, {}), std::invalid_argument);
        controller = NativeAQEControllerContext::create(access, proof);
        EXPECT_EQ(controller->next_id(access), 0);
        EXPECT_EQ(controller->ids(access, *snapshot)->next_id(), 1);
        EXPECT_EQ(controller->ids(access, *copy)->next_id(), 2);
        EXPECT_THROW(controller->ids(access, *other), std::invalid_argument);
        EXPECT_EQ(controller->next_id(access), 3);
    });
    heap.collect();
    execution::PlanningHeapHost foreign;
    foreign.invoke([&](execution::PlanningOwnerAccess &access) {
        EXPECT_THROW(controller->ids(access, *snapshot), std::logic_error);
    });
    heap.invoke([&](execution::PlanningOwnerAccess &access) {
        EXPECT_EQ(controller->ids(access, *snapshot)->next_id(), 4);
    });
    controller.reset();
    heap.collect();
}
} // namespace
