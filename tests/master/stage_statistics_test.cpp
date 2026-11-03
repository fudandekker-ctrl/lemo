#include "../schema_fixture.hpp"
#include "../native_task_plan_fixture.hpp"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/common/planning_trace.hpp"
#include "cspark/master/stage_statistics.hpp"
#include <algorithm>
#include "../selected_output_fixture.hpp"
#include "cspark/master/control_timings.hpp"
#include <functional>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
using namespace cspark;
void check(bool ok) { if (!ok) throw std::runtime_error("statistics assertion failed"); }
void rejects(const std::function<void()> &f) {
    bool rejected = false; try { f(); } catch (const std::exception &) { rejected = true; } check(rejected);
}
int main() {
    try {
        const auto plan = cspark::test::native_shuffle_tasks({"a", "b"}, 2);
        const std::string digest(64, 'a');
        std::vector<ResultManifest> selected{
            {{"q",0,0,2}, {{0,"/objects/a0",0,10},{1,"/objects/a1",3,20}}},
            {{"q",0,1,1}, {{0,"/objects/b0",0,15},{1,"/objects/b1",4,25}}}};
        auto summarize = [&](const auto &outputs) {
            const auto single = summarize_stage(plan,"q",digest,0,outputs);
            const auto batch = summarize_stages(plan,"q",digest,{{0,outputs}});
            check(encode_stage_statistics(single)==encode_stage_statistics(batch.at(0)));
            OutputTracker state(plan,"q",digest);
            cspark::test::register_outputs(state,outputs);
            check(encode_stage_statistics(single)==encode_stage_statistics(state.complete(0)->statistics));
            check(state.complete(0)->generation==1);
            return single;
        };
        auto reject_selection = [&](const auto &outputs) {
            rejects([&] { summarize_stage(plan,"q",digest,0,outputs); });
            rejects([&] { summarize_stages(plan,"q",digest,{{0,outputs}}); });
            OutputTracker state(plan,"q",digest);
            rejects([&] { cspark::test::register_outputs(state,outputs); state.complete(0); });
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
        cspark::test::register_outputs(fixed,selected);
        check(encode_stage_statistics(fixed.complete(0)->statistics)==encode_stage_statistics(result));
        const auto retained=fixed.materialization_snapshot(0);
        check(retained.get()==fixed.complete(0));
        check(&retained->statistics==&fixed.materialization_snapshot(0)->statistics);
        check(retained->retained_bytes>=sizeof(Materialization));
        fixed.invalidate(selected.front().identity);
        check(!fixed.ready(0) && retained->generation==1);
        check(encode_stage_statistics(retained->statistics)==encode_stage_statistics(result));
        rejects([&] { cspark::test::register_outputs(fixed,selected); });
        auto retry=selected;retry.front().identity.attempt_id++;
        cspark::test::register_outputs(fixed,retry);
        check(fixed.complete(0)->generation==2);
        check(fixed.materialization_snapshot(0).get()!=retained.get());
        check(retained->generation==1 && retained->statistics.selected.front()==selected.front().identity);
        std::shared_ptr<const Materialization> after_owner;
        {OutputTracker ephemeral(plan,"q",digest);cspark::test::register_outputs(ephemeral,selected);
            ephemeral.complete(0);after_owner=ephemeral.materialization_snapshot(0);}
        check(encode_stage_statistics(after_owner->statistics)==encode_stage_statistics(result));

        using Timing=ControlTimings;
        const auto nested=Timing::summarize({{Timing::ResultApply,0,10},{Timing::ResultCollect,1,3},
            {Timing::ResultCommit,3,9},{Timing::ResultLifecycle,9,10}},0,10);
        check(nested.coverage_ns[4]==10 && nested.coverage_ns[0]==0 &&
            nested.elapsed_ns[Timing::ResultApply]==10 && nested.elapsed_ns[Timing::ResultCommit]==6);
        const auto attempts=Timing::summarize({{Timing::TaskPrepare,0,10},{Timing::TaskReserve,0,3},
            {Timing::TaskWorkerCheck,3,4},{Timing::TaskPrepareCallback,4,5},{Timing::TaskRequestSave,5,10},
            {Timing::ResultSelect,8,15},{Timing::ResultCheckpoint,8,14},{Timing::ResultPublish,14,15}},0,15);
        check(attempts.coverage_ns[2]==8 && attempts.coverage_ns[6]==2 && attempts.coverage_ns[4]==5 &&
            attempts.elapsed_ns[Timing::TaskRequestSave]==5 && attempts.elapsed_ns[Timing::ResultCheckpoint]==6);
        const auto diagnostic=Timing::summarize({{Timing::TaskPrepare,2,5},
            {Timing::SchedulerTurn,0,10},{Timing::SchedulerRefresh,0,1},{Timing::SchedulerReady,1,2},{Timing::DagPoll,0,10}},0,10);
        check(diagnostic.coverage_ns[0]==7 && diagnostic.coverage_ns[2]==3 &&
            diagnostic.elapsed_ns[Timing::SchedulerTurn]==10 && diagnostic.elapsed_ns[Timing::SchedulerReady]==1);
        {
            unsetenv("CSPARK_QUERY_TRACE");
            Timing disabled; disabled.observe(Timing::TaskPrepare, 1);
            check(!disabled.enabled() && disabled.now()==0 && !WallIntervals().enabled());
            WallIntervals disabled_wall;
            {PlanningTraceContext context(disabled_wall);
                check(!PlanningTraceContext::current());
                check(trace_planning_call("disabled",[]{return 7;})==7);
            }
            setenv("CSPARK_QUERY_TRACE", "0", 1);
            check(!cspark_query_trace_enabled());
            setenv("CSPARK_QUERY_TRACE", "", 1);
            check(!cspark_query_trace_enabled());
            setenv("CSPARK_QUERY_TRACE","1",1);
            WallIntervals wall;const auto start=WallIntervals::Clock::now();wall.record("test",start);
            std::ostringstream out;wall.write_json(out);
            check(wall.enabled() && out.str().find("[\"test\",")!=std::string::npos && out.str().find("\"dropped_spans\":0")!=std::string::npos);
            int callbacks=0;
            {
                PlanningTraceContext context(wall);
                check(trace_planning_call("planning.return",[&]{++callbacks;return 11;})==11);
                rejects([&]{trace_planning_call("planning.throw",[]{throw std::runtime_error("expected");});});
                {PlanningTraceContext hidden(disabled_wall);check(!PlanningTraceContext::current());}
                check(PlanningTraceContext::current()==&wall);
            }
            check(!PlanningTraceContext::current() && callbacks==1);
            trace_planning_call("planning.outside",[]{});
            std::ostringstream phases;wall.write_json(phases);
            check(phases.str().find("planning.return")!=std::string::npos &&
                  phases.str().find("planning.throw")!=std::string::npos &&
                  phases.str().find("planning.outside")==std::string::npos);
            Timing control;control.observe(Timing::TaskPrepare,1);std::ostringstream trace;
            control.write_intervals(trace,0,control.now());check(trace.str().find("\"epoch_ns\":")!=std::string::npos);
            unsetenv("CSPARK_QUERY_TRACE");
        }
        auto scan = cspark::test::native_partitioned_scan({"a"}, 2);
        ResultManifest scan_output{{"q",0,0,0},{{0,"scan0",0,32},{1,"scan1",0,32}}};
        check(summarize_stage(scan,"q",digest,0,{scan_output}).port_partitions.at({0,0}).rows == 0);
        scan.stages[0].exchanges.clear();scan.stages[0].tasks[0].output_ports={{0,OutputLayout::Single,1,0,0}};
        scan.stages[0].table_output=TableOutput{0,raw_schema()};scan_output.table_output=true;scan_output.outputs.resize(1);
        rejects([&] { summarize_stage(scan,"q",digest,0,{scan_output}); });
        std::cout << "PASS selected statistics validation, explicit empty partitions, deterministic aggregation and overflow\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
