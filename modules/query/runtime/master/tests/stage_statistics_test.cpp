#include "gtest_runner.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/adaptive/stage_statistics.hpp"
#include <algorithm>
#include "../../../../../tests/selected_output_fixture.hpp"
#include <functional>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
using namespace lemo;
void check(bool ok) { if (!ok) throw std::runtime_error("statistics assertion failed"); }
void rejects(const std::function<void()> &f) {
    bool rejected = false; try { f(); } catch (const std::exception &) { rejected = true; } check(rejected);
}
void indexed_task_contract() {
    auto plan=test::native_shuffle_tasks({"a","b"},2);
    for(auto &stage:plan.stages)for(auto &task:stage.tasks) {
        if(!task.partition_id)task.partition_id=task.id;
        task.id=task.id?7:101;
        for(auto &input:task.inputs)if(input.producer)input.producer->task_id=input.producer->task_id?7:101;
    }
    const auto snapshot=make_plan_snapshot(plan,"indexed");
    check(!snapshot->find_task(999,101) && !snapshot->find_task(0,999));
    const auto first=snapshot->find_task(0,101);
    check(first && first->id==101 && snapshot->find_task(0,7)->id==7);
    auto revision=plan;revision.stages[0].tasks[0].inputs[0].uri+="-revision";
    const auto revised=make_plan_snapshot(revision,"indexed",snapshot);
    check(revised->find_task(0,101)->inputs[0].uri==revision.stages[0].tasks[0].inputs[0].uri);
    check(first->inputs[0].uri==plan.stages[0].tasks[0].inputs[0].uri);
    std::vector<ResultManifest> selected{
        {{"indexed",0,7,1},{{0,"/indexed/b0",0,15},{1,"/indexed/b1",4,25}}},
        {{"indexed",0,101,2},{{0,"/indexed/a0",0,10},{1,"/indexed/a1",3,20}}}};
    const auto expected=summarize_stage(plan,"indexed",snapshot->sha256(),0,selected);
    OutputTracker tracker(snapshot,"indexed",snapshot->sha256());
    test::register_outputs(tracker,selected);
    const auto actual=tracker.complete(0);
    check(encode_stage_statistics(expected)==encode_stage_statistics(actual->statistics));
    check(expected.selected[0].task_id==7 && expected.selected[1].task_id==101);
    check(tracker.complete(0)==actual && actual->generation==1);
    auto invalid=plan;invalid.stages[0].tasks[1].id=101;
    rejects([&]{make_plan_snapshot(invalid,"indexed");});
}
// Spark DAGSchedulerSuite's reused-dependency FetchFailed case: Job state
// may be gone while selected map outputs and their invalidation identity live.
void sql_job_materialization_contract() {
    auto plan=test::native_shuffle_tasks({"a","b"},2);
    auto first=make_plan_snapshot(plan,"sql-domain");
    OutputTracker tracker(first,"sql-domain",first->sha256());
    std::vector<ResultManifest> selected{
        {{"sql-domain",0,0,2},{{0,"/objects/a0",1,10},{1,"/objects/a1",3,20}}},
        {{"sql-domain",0,1,4},{{0,"/objects/b0",2,30},{1,"/objects/b1",1,40}}}};
    test::register_outputs(tracker,selected);
    const auto original=tracker.complete(0);
    const auto generation=original->generation;
    auto next=plan;next.result_stage=9;next.stages.back().id=9;
    auto second=make_plan_snapshot(next,"sql-domain");
    tracker.begin_job(second);
    check(tracker.selected_count(0)==2 && !tracker.ready(0));
    check(!tracker.statistics({0, 0}));
    const auto reused=tracker.complete(0);
    check(reused->generation>generation && reused->statistics.plan_sha256==second->sha256());
    const auto rollup = tracker.statistics({0, 0});
    check(rollup && rollup->generation == reused->generation && rollup->plan_sha256 == second->sha256());
    check(tracker.selected(0,1)->local.identity==selected[1].identity);
    check(tracker.invalidate(selected[0].identity) && tracker.selected_count(0)==1);
    auto replacement=selected[0];replacement.identity.attempt_id=6;
    test::register_outputs(tracker,{replacement});tracker.complete(0);
    check(!tracker.invalidate(selected[0].identity) && tracker.selected_count(0)==2);
    // An intervening Job that does not use this dependency cannot discard it.
    auto unrelated=plan;unrelated.stages[0].id=10;unrelated.stages[1].id=11;unrelated.result_stage=11;
    for(auto &task:unrelated.stages[1].tasks)for(auto &input:task.inputs)if(input.producer)input.producer->stage_id=10;
    tracker.begin_job(make_plan_snapshot(unrelated,"sql-domain"));
    next.stages.back().id=12;next.result_stage=12;
    tracker.begin_job(make_plan_snapshot(next,"sql-domain"));
    check(tracker.selected_count(0)==2 && tracker.selected(0,0)->local.identity==replacement.identity);
    auto changed=next;changed.stages[0].tasks[0].inputs[0].uri+="-another-snapshot";
    rejects([&]{tracker.begin_job(make_plan_snapshot(changed,"sql-domain"));});
    check(tracker.selected_count(0)==2);
    rejects([&]{tracker.begin_job(make_plan_snapshot(next,"another-sql"));});
    tracker.release();rejects([&]{tracker.begin_job(second);});
}

static int run_contract() {
    try {
        indexed_task_contract();
        sql_job_materialization_contract();
        const auto plan = lemo::test::native_shuffle_tasks({"a", "b"}, 2);
        const std::string digest(64, 'a');
        std::vector<ResultManifest> selected{
            {{"q",0,0,2}, {{0,"/objects/a0",0,10},{1,"/objects/a1",3,20}}},
            {{"q",0,1,1}, {{0,"/objects/b0",0,15},{1,"/objects/b1",4,25}}}};
        auto summarize = [&](const auto &outputs) {
            const auto single = summarize_stage(plan,"q",digest,0,outputs);
            const auto batch = summarize_stages(plan,"q",digest,{{0,outputs}});
            check(encode_stage_statistics(single)==encode_stage_statistics(batch.at(0)));
            OutputTracker state(plan,"q",digest);
            lemo::test::register_outputs(state,outputs);
            check(encode_stage_statistics(single)==encode_stage_statistics(state.complete(0)->statistics));
            check(state.complete(0)->generation==1);
            return single;
        };
        auto reject_selection = [&](const auto &outputs) {
            rejects([&] { summarize_stage(plan,"q",digest,0,outputs); });
            rejects([&] { summarize_stages(plan,"q",digest,{{0,outputs}}); });
            OutputTracker state(plan,"q",digest);
            rejects([&] { lemo::test::register_outputs(state,outputs); state.complete(0); });
            check(!state.ready(0));
        };
        const auto result = summarize(selected);
        check(result.port_partitions.at({0,0}).rows == 0 && result.port_partitions.at({0,0}).stored_bytes == 25);
        check(result.port_partitions.at({0,1}).rows == 7 && result.port_partitions.at({0,1}).stored_bytes == 45);
        check(encode_stage_statistics(result) == encode_stage_statistics(summarize(selected)));
        // The validated hexadecimal digest is an unquoted token in diagnostic output.
        check(encode_stage_statistics(result) == "stage 0 query \"q\" plan_sha256 " + digest +
            "\nselected 0 2\nselected 1 1\npartition 0 rows 0 stored_bytes 25\n"
            "partition 1 rows 7 stored_bytes 45\nend_stage\n");
        auto bad = selected; bad.pop_back(); reject_selection(bad);
        bad = selected; bad[1].identity = bad[0].identity; reject_selection(bad);
        bad[1].identity.attempt_id++; reject_selection(bad);
        for (int which = 0; which < 3; ++which) {
            bad = selected;
            if (which == 0) bad[0].identity.query_id = "wrong";
            if (which == 1) bad[0].identity.stage_id = 1;
            if (which == 2) bad[0].identity.task_id = 999;
            reject_selection(bad);
        }
        bad = selected; bad[0].outputs.pop_back(); reject_selection(bad);
        bad = selected; bad[0].outputs[1].partition = 0; reject_selection(bad);
        bad = selected; bad[0].outputs[1].path = "/objects/a0"; reject_selection(bad);
        bad = selected; bad[0].outputs[0].rows = std::numeric_limits<uint64_t>::max();
        bad[1].outputs[0].rows = 1; reject_selection(bad);
        bad = selected; bad[0].outputs[0].bytes = std::numeric_limits<uint64_t>::max();
        reject_selection(bad);
        rejects([&] { summarize_stage(plan,"q","invalid",0,selected); });
        std::map<uint32_t,std::vector<ResultManifest>> all{{0,selected}};
        for (const auto &stage : plan.stages) if (stage.id!=0) {
            for (const auto &task : stage.tasks)
                all[stage.id].push_back({{"q",stage.id,task.id,0},
                    {{task.output_ports[0].partition,"s"+std::to_string(stage.id)+"t"+std::to_string(task.id),0,24}}});
        }
        const auto batch = summarize_stages(plan,"q",digest,all);
        for (const auto &entry : all)
            check(encode_stage_statistics(batch.at(entry.first))==
                encode_stage_statistics(summarize_stage(plan,"q",digest,entry.first,entry.second)));
        rejects([&] { summarize_stages(plan,"q","invalid",all); });
        rejects([&] { summarize_stages(plan,"",digest,{}); });
        rejects([&] { summarize_stages(plan,"q",digest,{{999,selected}}); });
        auto invalid_plan=plan;invalid_plan.stages.back().id=invalid_plan.stages.front().id;
        rejects([&] { summarize_stages(invalid_plan,"q",digest,{{0,selected}}); });
        check(summarize_stages(plan,"q",digest,{}).empty());
        rejects([&] { OutputTracker state(invalid_plan,"q",digest); });
        auto invalid_wire_plan=plan;invalid_wire_plan.strategy_reason.push_back('\0');
        rejects([&] { OutputTracker state(invalid_wire_plan,"q",digest); });
        rejects([&] { OutputTracker state(plan,"",digest); });
        auto caller_plan=plan;
        OutputTracker fixed(caller_plan,"q",digest);
        caller_plan.stages.clear();
        lemo::test::register_outputs(fixed,selected);
        check(encode_stage_statistics(fixed.complete(0)->statistics)==encode_stage_statistics(result));
        const auto retained=fixed.materialization_snapshot(0);
        check(retained.get()==fixed.complete(0));
        check(&retained->statistics==&fixed.materialization_snapshot(0)->statistics);
        check(retained->retained_bytes>=sizeof(Materialization));
        fixed.invalidate(selected.front().identity);
        check(!fixed.ready(0) && retained->generation==1);
        check(encode_stage_statistics(retained->statistics)==encode_stage_statistics(result));
        rejects([&] { lemo::test::register_outputs(fixed,selected); });
        auto retry=selected;retry.front().identity.attempt_id++;
        lemo::test::register_outputs(fixed,retry);
        check(fixed.complete(0)->generation==2);
        check(fixed.materialization_snapshot(0).get()!=retained.get());
        check(retained->generation==1 && retained->statistics.selected.front()==selected.front().identity);
        std::shared_ptr<const Materialization> after_owner;
        {OutputTracker ephemeral(plan,"q",digest);lemo::test::register_outputs(ephemeral,selected);
            ephemeral.complete(0);after_owner=ephemeral.materialization_snapshot(0);}
        check(encode_stage_statistics(after_owner->statistics)==encode_stage_statistics(result));

        auto scan = lemo::test::native_partitioned_scan({"a"}, 2);
        ResultManifest scan_output{{"q",0,0,0},{{0,"scan0",0,32},{1,"scan1",0,32}}};
        check(summarize_stage(scan,"q",digest,0,{scan_output}).port_partitions.at({0,0}).rows == 0);
        scan.stages[0].exchanges.clear();scan.stages[0].tasks[0].output_ports={{0,OutputLayout::Single,1,0,0}};
        scan.stages[0].table_output=TableOutput{0,raw_schema()};scan_output.table_output=true;scan_output.outputs.resize(1);
        rejects([&] { summarize_stage(scan,"q",digest,0,{scan_output}); });
        std::cout << "PASS selected statistics validation, explicit empty partitions, deterministic aggregation and overflow\n";
    } catch (const std::exception &e) { ADD_FAILURE() << e.what() << '\n'; return 1; }
    return 0;
}

TEST(StageStatistics, StageStatisticsFromSelectedTaskResults) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

namespace {
class StageStatisticsContracts : public ::testing::Test {
protected:
    ExecutionPlan plan;
    const std::string digest = std::string(64, 'a');
    std::vector<ResultManifest> selected;
    void SetUp() override {
        // Only native plan/receipt metadata is consumed; no source file is opened.
        plan = test::native_shuffle_tasks({"/fixture/a.parquet", "/fixture/b.parquet"}, 2);
        selected = {
            {{"q", 0, 0, 2}, {{0, "/objects/a0", 2, 10}, {1, "/objects/a1", 3, 20}}},
            {{"q", 0, 1, 4}, {{0, "/objects/b0", 5, 30}, {1, "/objects/b1", 7, 40}}}
        };
    }
    void expect_normal(const StageStatistics &value, uint32_t port = 0) const {
        EXPECT_EQ(value.query_id, "q");
        EXPECT_EQ(value.plan_sha256, digest);
        EXPECT_EQ(value.stage_id, 0u);
        ASSERT_EQ(value.selected.size(), 2u);
        EXPECT_EQ(value.selected[0], (TaskIdentity{"q", 0, 0, 2}));
        EXPECT_EQ(value.selected[1], (TaskIdentity{"q", 0, 1, 4}));
        ASSERT_EQ(value.port_partitions.size(), 2u);
        EXPECT_EQ(value.port_partitions.at({port, 0}).rows, 7u);
        EXPECT_EQ(value.port_partitions.at({port, 0}).stored_bytes, 40u);
        EXPECT_EQ(value.port_partitions.at({port, 1}).rows, 10u);
        EXPECT_EQ(value.port_partitions.at({port, 1}).stored_bytes, 60u);
    }
};
}

TEST_F(StageStatisticsContracts, QueryOnlyCurrentSelectionByPortPartitionAndProducer) {
    OutputTracker tracker(plan, "q", digest);
    EXPECT_FALSE(tracker.statistics({0, 0}));
    test::register_outputs(tracker, {selected.front()});
    EXPECT_FALSE(tracker.statistics({0, 0, 0, selected.front().identity}));
    test::register_outputs(tracker, {selected.back()});
    EXPECT_FALSE(tracker.statistics({0, 0}));
    tracker.complete(0);
    const auto all = tracker.statistics({0, 0});
    ASSERT_TRUE(all);
    EXPECT_EQ(all->query_id, "q");
    EXPECT_EQ(all->plan_sha256, digest);
    EXPECT_EQ(all->generation, 1u);
    EXPECT_EQ(all->selected_tasks, 2u);
    EXPECT_EQ(all->partitions, 2u);
    EXPECT_EQ(all->summary.rows, 17u);
    EXPECT_EQ(all->summary.stored_bytes, 100u);
    EXPECT_FALSE(all->summary.estimated_rows);
    const auto bucket = tracker.statistics({0, 0, 1});
    ASSERT_TRUE(bucket);
    EXPECT_EQ(bucket->summary.rows, 10u);
    EXPECT_EQ(bucket->summary.stored_bytes, 60u);
    const auto id = selected.front().identity;
    const auto task = tracker.statistics({0, 0, {}, id});
    ASSERT_TRUE(task);
    EXPECT_EQ(task->summary.rows, 5u);
    EXPECT_EQ(task->summary.stored_bytes, 30u);
    const auto block = tracker.statistics({0, 0, 0, id});
    ASSERT_TRUE(block);
    EXPECT_EQ(block->summary.rows, 2u);
    EXPECT_EQ(block->summary.stored_bytes, 10u);
    EXPECT_FALSE(tracker.statistics({0, 1}));
    EXPECT_FALSE(tracker.statistics({0, 0, 2}));
    EXPECT_FALSE(tracker.statistics({0, 1, {}, id}));
    EXPECT_FALSE(tracker.statistics({0, 0, 2, id}));
    EXPECT_FALSE(tracker.statistics({0, 0, 0, TaskIdentity{"other", 0, 0, 2}}));
    ASSERT_TRUE(tracker.invalidate(id));
    EXPECT_FALSE(tracker.statistics({0, 0}));
    auto retry = selected.front();
    ++retry.identity.attempt_id;
    retry.outputs[0].rows = 0;
    test::register_outputs(tracker, {retry});
    tracker.complete(0);
    EXPECT_FALSE(tracker.statistics({0, 0, 0, id}));
    const auto repaired = tracker.statistics({0, 0});
    ASSERT_TRUE(repaired);
    EXPECT_EQ(repaired->generation, 2u);
    EXPECT_EQ(repaired->summary.rows, 15u);
    const auto zero = tracker.statistics({0, 0, 0, retry.identity});
    ASSERT_TRUE(zero);
    EXPECT_EQ(zero->summary.rows, 0u);
    EXPECT_EQ(zero->summary.stored_bytes, 10u);
    tracker.release();
    EXPECT_FALSE(tracker.statistics({0, 0}));
}

TEST_F(StageStatisticsContracts, ReceiptAndFileOrderingDoNotChangeFixedStatisticsOrDiagnosticOrder) {
    const auto expected = "stage 0 query \"q\" plan_sha256 " + digest +
        "\nselected 0 2\nselected 1 4\npartition 0 rows 7 stored_bytes 40\n"
        "partition 1 rows 10 stored_bytes 60\nend_stage\n";
    for (unsigned mode = 0; mode < 8; ++mode) {
        SCOPED_TRACE(mode);
        auto receipts = selected;
        if (mode & 1) std::reverse(receipts[0].outputs.begin(), receipts[0].outputs.end());
        if (mode & 2) std::reverse(receipts[1].outputs.begin(), receipts[1].outputs.end());
        if (mode & 4) std::reverse(receipts.begin(), receipts.end());
        const auto value = summarize_stage(plan, "q", digest, 0, receipts);
        expect_normal(value);
        EXPECT_EQ(encode_stage_statistics(value), expected);
        const auto batch = summarize_stages(plan, "q", digest, {{0, receipts}});
        ASSERT_EQ(batch.size(), 1u);
        expect_normal(batch.at(0));
        EXPECT_EQ(encode_stage_statistics(batch.at(0)), expected);
    }
}

TEST_F(StageStatisticsContracts, DiagnosticEncodingKeepsPortCoordinatesAndMapOrdering) {
    StageStatistics value{"q", digest, 0, {{"q", 0, 0, 2}, {"q", 0, 1, 4}}, {}};
    // Encoding accepts a statistics value; no unsupported computation output
    // port is fabricated in a native plan just to exercise diagnostic formatting.
    value.port_partitions[{5, 1}] = {11, 90};
    value.port_partitions[{0, 1}] = {10, 60};
    value.port_partitions[{5, 0}] = {9, 80};
    value.port_partitions[{0, 0}] = {7, 40};
    EXPECT_EQ(encode_stage_statistics(value), "stage 0 query \"q\" plan_sha256 " + digest +
        "\nselected 0 2\nselected 1 4\npartition 0 rows 7 stored_bytes 40\n"
        "partition 1 rows 10 stored_bytes 60\nport 5 partition 0 rows 9 stored_bytes 80\n"
        "port 5 partition 1 rows 11 stored_bytes 90\nend_stage\n");
    EXPECT_EQ(value.port_partitions.at({0, 0}).rows, 7u);
    EXPECT_EQ(value.port_partitions.at({5, 0}).rows, 9u);
}

TEST_F(StageStatisticsContracts, CrossTaskPathAliasesAndEmptyPathsRejectWithoutMutatingReceipts) {
    for (const std::string path : {std::string("/objects/a0"), std::string("/objects/./a0"),
                                  std::string("/objects/sub/../a0"), std::string{}}) {
        SCOPED_TRACE(path);
        auto receipts = selected;
        receipts[1].outputs[0].path = path;
        try {
            (void)summarize_stage(plan, "q", digest, 0, receipts);
            FAIL() << "duplicate/empty path was accepted";
        } catch (const std::invalid_argument &error) {
            EXPECT_EQ(std::string(error.what()), "stage statistics: duplicate or empty output path");
        }
        EXPECT_EQ(receipts[1].outputs[0].path, std::filesystem::path(path));
        EXPECT_EQ(receipts[0].outputs[0].path, std::filesystem::path("/objects/a0"));
        EXPECT_EQ(receipts[1].identity, (TaskIdentity{"q", 0, 1, 4}));
        expect_normal(summarize_stage(plan, "q", digest, 0, selected));
    }
}

TEST_F(StageStatisticsContracts, ExactUint64TotalsAreLegalAndOnlyOverflowingBucketIsRejected) {
    const auto maximum = std::numeric_limits<uint64_t>::max();
    auto exact = selected;
    exact[0].outputs[0].rows = maximum; exact[1].outputs[0].rows = 0;
    exact[0].outputs[0].bytes = maximum - 30;
    const auto value = summarize_stage(plan, "q", digest, 0, exact);
    EXPECT_EQ(value.port_partitions.at({0, 0}).rows, maximum);
    EXPECT_EQ(value.port_partitions.at({0, 0}).stored_bytes, maximum);
    EXPECT_EQ(value.port_partitions.at({0, 1}).rows, 10u);
    EXPECT_EQ(value.port_partitions.at({0, 1}).stored_bytes, 60u);
    auto row_overflow = exact; row_overflow[1].outputs[0].rows = 1;
    EXPECT_THROW(summarize_stage(plan, "q", digest, 0, row_overflow), std::invalid_argument);
    auto byte_overflow = exact; byte_overflow[1].outputs[0].bytes = 31;
    EXPECT_THROW(summarize_stage(plan, "q", digest, 0, byte_overflow), std::invalid_argument);
    EXPECT_EQ(exact[0].outputs[0].rows, maximum);
    EXPECT_EQ(exact[1].outputs[0].rows, 0u);
    EXPECT_EQ(summarize_stage(plan, "q", digest, 0, exact).port_partitions.at({0, 0}).stored_bytes, maximum);
}

TEST_F(StageStatisticsContracts, FailedCompletionDoesNotConsumeGenerationAndCanRepairOneAttempt) {
    auto overflowing = selected;
    overflowing[0].outputs[0].rows = std::numeric_limits<uint64_t>::max();
    overflowing[1].outputs[0].rows = 1;
    OutputTracker tracker(plan, "q", digest);
    test::register_outputs(tracker, overflowing);
    const auto *preserved = tracker.selected(0, 0);
    ASSERT_NE(preserved, nullptr);
    for (unsigned retry = 0; retry < 2; ++retry) {
        EXPECT_THROW(tracker.complete(0), std::invalid_argument);
        EXPECT_FALSE(tracker.ready(0));
        EXPECT_EQ(tracker.epoch(), 2u);
        EXPECT_EQ(tracker.selected_count(0), 2u);
        EXPECT_EQ(tracker.selected(0, 0), preserved);
        EXPECT_THROW(tracker.materialization_snapshot(0), std::invalid_argument);
    }
    ASSERT_TRUE(tracker.invalidate(overflowing[1].identity));
    auto repaired = overflowing[1]; ++repaired.identity.attempt_id; repaired.outputs[0].rows = 0;
    ASSERT_TRUE(tracker.register_selected(test::selected_output(repaired)));
    const auto *view = tracker.complete(0);
    ASSERT_NE(view, nullptr);
    EXPECT_EQ(view->generation, 1u);
    EXPECT_EQ(view->statistics.port_partitions.at({0, 0}).rows, std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(view->statistics.port_partitions.at({0, 1}).rows, 10u);
    const auto rollup = tracker.statistics({0, 0});
    ASSERT_TRUE(rollup);
    EXPECT_FALSE(rollup->summary.rows);
    EXPECT_EQ(rollup->summary.stored_bytes, 100u);
    EXPECT_EQ(tracker.epoch(), 4u);
    EXPECT_EQ(tracker.selected(0, 0), preserved);
    EXPECT_FALSE(tracker.invalidate(overflowing[1].identity));
    EXPECT_EQ(tracker.complete(0), view);
}

TEST_F(StageStatisticsContracts, MaterializedRecheckUsesSelectedBlocksRatherThanCachedDerivedTotals) {
    OutputTracker tracker(plan, "q", digest);
    test::register_outputs(tracker, selected); tracker.complete(0);
    const auto snapshot = tracker.materialization_snapshot(0);
    auto derived = *snapshot;
    derived.statistics.port_partitions.at({0, 0}).rows = 999;
    derived.statistics.port_partitions.at({0, 1}).stored_bytes = 999;
    derived.statistics.selected[0].attempt_id = 99;
    expect_normal(summarize_materialized_stage(plan, derived));
    auto foreign = std::make_shared<ResultManifest>(*derived.blocks.producers[0]);
    foreign->identity.query_id = "foreign";
    derived.blocks.producers[0] = foreign;
    EXPECT_THROW(summarize_materialized_stage(plan, derived), std::invalid_argument);
    expect_normal(snapshot->statistics);
    EXPECT_EQ(tracker.materialization_snapshot(0), snapshot);
    EXPECT_EQ(snapshot->generation, 1u);
    EXPECT_EQ(tracker.epoch(), 2u);
}

TEST_F(StageStatisticsContracts, DownstreamStatisticsFailureKeepsProducerGenerationAndOwnersUnchanged) {
    OutputTracker tracker(plan, "q", digest);
    test::register_outputs(tracker, selected); tracker.complete(0);
    const auto producer = tracker.materialization_snapshot(0);
    const auto *owner = tracker.selected(0, 0);
    const auto maximum = std::numeric_limits<uint64_t>::max();
    std::vector<ResultManifest> downstream{
        {{"q", 1, 0, 0}, {{0, "/objects/result-a", 3, maximum - 60}}},
        {{"q", 1, 1, 0}, {{0, "/objects/result-b", 4, 61}}}
    };
    test::register_outputs(tracker, downstream);
    EXPECT_THROW(tracker.complete(1), std::invalid_argument);
    EXPECT_FALSE(tracker.ready(1)); EXPECT_TRUE(tracker.ready(0));
    EXPECT_EQ(tracker.materialization_snapshot(0), producer);
    EXPECT_EQ(tracker.selected(0, 0), owner);
    EXPECT_EQ(tracker.epoch(), 4u);
    expect_normal(producer->statistics);
    ASSERT_TRUE(tracker.invalidate(downstream[1].identity));
    auto repaired = downstream[1]; repaired.identity.attempt_id = 1; repaired.outputs[0].bytes = 60;
    ASSERT_TRUE(tracker.register_selected(test::selected_output(repaired)));
    const auto *result = tracker.complete(1);
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->generation, 1u);
    EXPECT_EQ(result->statistics.port_partitions.at({0, 0}).stored_bytes, maximum);
    EXPECT_EQ(result->statistics.port_partitions.at({0, 0}).rows, 7u);
    EXPECT_EQ(producer->generation, 1u);
    EXPECT_EQ(tracker.materialization_snapshot(0), producer);
    EXPECT_EQ(tracker.selected(0, 0), owner);
    EXPECT_EQ(tracker.epoch(), 6u);
}

TEST_F(StageStatisticsContracts, ZeroRowsWithStoredBytesRemainCompleteExplicitOutputBuckets) {
    auto empty = selected;
    for (auto &manifest : empty) for (auto &file : manifest.outputs) file.rows = 0;
    const auto value = summarize_stage(plan, "q", digest, 0, empty);
    ASSERT_EQ(value.port_partitions.size(), 2u);
    EXPECT_EQ(value.port_partitions.at({0, 0}).rows, 0u);
    EXPECT_EQ(value.port_partitions.at({0, 1}).rows, 0u);
    EXPECT_EQ(value.port_partitions.at({0, 0}).stored_bytes, 40u);
    EXPECT_EQ(value.port_partitions.at({0, 1}).stored_bytes, 60u);
    OutputTracker tracker(plan, "q", digest);
    test::register_outputs(tracker, empty);
    const auto *view = tracker.complete(0);
    ASSERT_NE(view, nullptr);
    EXPECT_EQ(view->blocks.size(), 4u);
    EXPECT_EQ(view->generation, 1u);
    const auto block = tracker.block({0, 0, 0, 0});
    ASSERT_TRUE(block);
    EXPECT_EQ(block->output.rows, 0u);
    EXPECT_EQ(block->output.bytes, 10u);
    ASSERT_NE(tracker.selected(0, 0), nullptr);
    EXPECT_FALSE(tracker.selected(0, 0)->has_compact_empty_buckets());
    EXPECT_THROW(summarize_stage(plan, "q", digest, 0, {empty.front()}), std::invalid_argument);
    EXPECT_TRUE(tracker.ready(0));
    EXPECT_EQ(tracker.complete(0), view);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
