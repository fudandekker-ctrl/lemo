#include "gtest_runner.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"

namespace {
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
