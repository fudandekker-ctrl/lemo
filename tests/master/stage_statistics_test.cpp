#include "../task_plan_fixture.hpp"
#include "../legacy_planning_api.hpp"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/optimizer_feedback.hpp"
#include "cspark/master/relational_planning.hpp"
#include "../plan/relational_fixture.hpp"
#include <algorithm>
#include "cspark/master/materialization.hpp"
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
std::map<uint32_t, std::vector<ResultManifest>> feedback_outputs(const ExecutionPlan &plan, uint64_t rows = 1) {
    std::map<uint32_t, std::vector<ResultManifest>> selected;
    for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) {
        ResultManifest result{{"feedback",stage.id,task.id,7},stage.operation,{}};
        const auto spec = plan_task_spec(plan,stage,task,result.identity,"/validate");
        for (const auto &port : spec.output_ports) {
            for (uint32_t i=0; i<(partitioned_output(port.layout)?port.buckets:1); ++i)
                result.outputs.push_back({partitioned_output(port.layout)?i:port.partition,
                    "s"+std::to_string(stage.id)+"-t"+std::to_string(task.id)+"-p"+std::to_string(port.port)+"-b"+std::to_string(i),rows,32,port.port});
        }
        selected[stage.id].push_back(std::move(result));
    }
    return selected;
}
void feedback_contracts() {
    const auto bound = relational_join_fixture();
    TableCatalog sources;
    for (const auto &source : bound.graph->sources) sources.emplace(source.table,TableDefinition({source.table+".parquet"},source.definition.schema));
    auto compiled = compile_bound_graph(bound,sources,3,JoinStrategy::Shuffle);
    const auto root = bound.graph->operators.outputs[0].node;
    auto &binding = *std::find_if(compiled.bindings.begin(),compiled.bindings.end(),[&](const auto &b){return b.node==root;});
    binding.statistics.rows = {12,StatisticsKind::Estimated,{StatisticsOrigin::Derived,StatisticsUnavailable::None}};
    binding.statistics.logical_bytes = {1234,StatisticsKind::Estimated,{StatisticsOrigin::TypeModel,StatisticsUnavailable::None}};
    binding.statistics.rows_upper_bound = 2;
    auto evidence = make_optimizer_feedback_plan(compiled);
    const auto selected = feedback_outputs(compiled.plan);
    const std::string digest(64,'a');
    auto report = collect_optimizer_feedback(*evidence,compiled.plan,compiled.plan,"feedback",digest,selected);
    const auto find = [&](const auto &r) -> const OptimizerNodeFeedback & {
        const auto it=std::find_if(r.nodes.begin(),r.nodes.end(),[&](const auto &n){return n.expected.node==root;});
        check(it!=r.nodes.end());return *it;
    };
    const auto &observed = find(report);
    const auto &result_stage = *std::find_if(compiled.plan.stages.begin(),compiled.plan.stages.end(),[&](const auto &s){return s.id==compiled.plan.result_stage;});
    check(observed.actual_rows == result_stage.tasks.size());
    check(observed.actual_stored_bytes == result_stage.tasks.size()*32);
    check(observed.row_q_error && *observed.row_q_error == 12.0L/result_stage.tasks.size());
    check(observed.within_upper_bound == (result_stage.tasks.size()<=2));
    check(observed.selected_tasks == result_stage.tasks.size() && observed.selected[0].attempt_id==7);
    const auto text=encode_optimizer_feedback(report);
    check(text.find("actual_logical_bytes unknown not-collected")!=std::string::npos);
    check(text.find("estimated_logical_bytes 1234 estimated")!=std::string::npos);
    check(std::any_of(report.nodes.begin(),report.nodes.end(),[](const auto &n){return !n.actual_rows;}));
    auto missing=selected;missing.erase(compiled.plan.result_stage);
    check(find(collect_optimizer_feedback(*evidence,compiled.plan,compiled.plan,"feedback",digest,missing)).observation=="missing-selected-stage");
    auto duplicate=selected;duplicate.begin()->second.push_back(duplicate.begin()->second.front());
    rejects([&]{collect_optimizer_feedback(*evidence,compiled.plan,compiled.plan,"feedback",digest,duplicate);});
    auto wrong=selected;wrong.begin()->second.front().identity.query_id="wrong";
    rejects([&]{collect_optimizer_feedback(*evidence,compiled.plan,compiled.plan,"feedback",digest,wrong);});
    auto changed=compiled.plan;changed.strategy_reason+=" changed";
    rejects([&]{collect_optimizer_feedback(*evidence,changed,compiled.plan,"feedback",digest,selected);});
    changed=compiled.plan;
    auto &stage=*std::find_if(changed.stages.begin(),changed.stages.end(),[&](const auto &s){return s.id==changed.result_stage;});
    stage.tasks.front().local_plan=*stage.local_plan;
    check(find(collect_optimizer_feedback(*evidence,compiled.plan,changed,"feedback",digest,feedback_outputs(changed))).observation=="effective-stage-changed");
    changed=compiled.plan;
    auto upstream=std::find_if(changed.stages.begin(),changed.stages.end(),[&](const auto &s){return s.id!=changed.result_stage;});
    check(upstream!=changed.stages.end());
    upstream->tasks.front().local_plan=*upstream->local_plan;
    check(find(collect_optimizer_feedback(*evidence,compiled.plan,changed,"feedback",digest,feedback_outputs(changed))).observation=="effective-input-lineage-changed");
    check(find(collect_optimizer_feedback(*evidence,compiled.plan,compiled.plan,"feedback",digest,feedback_outputs(compiled.plan,0))).row_comparison=="zero-mismatch");
    binding.statistics.rows={0,StatisticsKind::Estimated,{}};
    auto empty=make_optimizer_feedback_plan(compiled);
    check(find(collect_optimizer_feedback(*empty,compiled.plan,compiled.plan,"feedback",digest,feedback_outputs(compiled.plan,0))).row_q_error==1);
    binding.statistics.rows={1,StatisticsKind::UpperBound,{}};
    auto upper=make_optimizer_feedback_plan(compiled);
    check(!find(collect_optimizer_feedback(*upper,compiled.plan,compiled.plan,"feedback",digest,selected)).row_q_error);
    binding.statistics.rows={99,StatisticsKind::Exact,{}};
    auto exact=make_optimizer_feedback_plan(compiled);
    check(find(collect_optimizer_feedback(*exact,compiled.plan,compiled.plan,"feedback",digest,selected)).row_comparison=="exact-mismatch");
    binding.statistics.rows={};
    auto unknown=make_optimizer_feedback_plan(compiled);
    check(find(collect_optimizer_feedback(*unknown,compiled.plan,compiled.plan,"feedback",digest,selected)).row_comparison=="estimate-unknown");
    // Mutating the compilation's estimates did not mutate the earlier snapshot.
    check(find(collect_optimizer_feedback(*evidence,compiled.plan,compiled.plan,"feedback",digest,selected)).expected.estimated_rows.value==12);
    auto zero=make_optimizer_feedback_plan(compiled,0);
    const auto omitted=collect_optimizer_feedback(*zero,compiled.plan,compiled.plan,"feedback",digest,selected);
    check(omitted.nodes.empty() && omitted.omitted_nodes==report.nodes.size());
    rejects([&]{make_optimizer_feedback_plan(compiled,10001);});
    // A direct source producer is observable; a repeated Input from a Stage
    // is not. Identity removal reuses the canonical estimate, not an old guess.
    BoundPlan scan; scan.format_version=4;scan.graph=BoundOperatorGraph{};
    const auto schema=bound.graph->sources.front().definition.schema;
    scan.graph->sources={{1,"scan","s",TableDefinition({},schema)}};
    scan.graph->operators.inputs={{1,schema}};
    LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
    LocalPlanNode identity;identity.id=2;identity.kind=LocalNodeKind::Project;identity.children={1};identity.schema=schema;
    for(const auto &field:schema)identity.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}));
    scan.graph->operators.nodes={input,identity};scan.graph->operators.outputs={{0,2,true}};
    auto direct=compile_bound_graph(scan,{{"scan",TableDefinition({"scan-a","scan-b"},schema)}},3,JoinStrategy::Auto);
    auto direct_evidence=make_optimizer_feedback_plan(direct);
    const auto direct_report=collect_optimizer_feedback(*direct_evidence,direct.plan,direct.plan,"feedback",digest,feedback_outputs(direct.plan));
    check(direct.identity_aliases.count(2));
    check(direct_report.nodes.size()==2 && direct_report.nodes[0].actual_rows && direct_report.nodes[1].actual_rows);
    check(direct_report.nodes[1].expected.canonical_node==1 && direct_report.nodes[1].actual_rows==direct_report.nodes[0].actual_rows);
    report.nodes.resize(10000,report.nodes.front());
    check(encode_optimizer_feedback(report).size()<=1024*1024);
}

int main() {
    try {
        feedback_contracts();
        const auto plan = cspark::test::aggregate_tasks({"a", "b"}, 2);
        const std::string digest(64, 'a');
        std::vector<ResultManifest> selected{
            {{"q",0,0,2}, TaskOperation::LocalPlan, {{0,"a0",0,10},{1,"a1",3,20}}},
            {{"q",0,1,1}, TaskOperation::LocalPlan, {{0,"b0",0,15},{1,"b1",4,25}}}};
        auto summarize = [&](const auto &outputs) {
            const auto single = summarize_stage(plan,"q",digest,0,outputs);
            const auto batch = summarize_stages(plan,"q",digest,{{0,outputs}});
            check(encode_stage_statistics(single)==encode_stage_statistics(batch.at(0)));
            MaterializationState state(plan,"q",digest);
            check(encode_stage_statistics(single)==encode_stage_statistics(state.commit(0,outputs).statistics));
            check(state.commit(0,outputs).generation==1);
            return single;
        };
        auto reject_selection = [&](const auto &outputs) {
            rejects([&] { summarize_stage(plan,"q",digest,0,outputs); });
            rejects([&] { summarize_stages(plan,"q",digest,{{0,outputs}}); });
            MaterializationState state(plan,"q",digest);
            rejects([&] { state.commit(0,outputs); });
            check(!state.ready(0));
        };
        const auto result = summarize(selected);
        check(result.partitions.at(0).rows == 0 && result.partitions.at(0).stored_bytes == 25);
        check(result.partitions.at(1).rows == 7 && result.partitions.at(1).stored_bytes == 45);
        check(encode_stage_statistics(result) == encode_stage_statistics(summarize(selected)));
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
        bad = selected; bad[0].outputs[1].path = "a0"; reject_selection(bad);
        bad = selected; bad[0].outputs[0].rows = std::numeric_limits<uint64_t>::max();
        bad[1].outputs[0].rows = 1; reject_selection(bad);
        bad = selected; bad[0].outputs[0].bytes = std::numeric_limits<uint64_t>::max();
        reject_selection(bad);
        bad = selected; bad[0].operation = static_cast<TaskOperation>(0); reject_selection(bad);
        rejects([&] { summarize_stage(plan,"q","invalid",0,selected); });
        std::map<uint32_t,std::vector<ResultManifest>> all{{0,selected}};
        for (const auto &stage : plan.stages) if (stage.id!=0) {
            for (const auto &task : stage.tasks)
                all[stage.id].push_back({{"q",stage.id,task.id,0},stage.operation,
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
        rejects([&] { MaterializationState state(invalid_plan,"q",digest); });
        auto invalid_wire_plan=plan;invalid_wire_plan.strategy_reason.push_back('\0');
        rejects([&] { MaterializationState state(invalid_wire_plan,"q",digest); });
        rejects([&] { MaterializationState state(plan,"",digest); });
        auto caller_plan=plan;
        MaterializationState fixed(caller_plan,"q",digest);
        caller_plan.stages.clear();
        check(encode_stage_statistics(fixed.commit(0,selected).statistics)==encode_stage_statistics(result));
        fixed.invalidate(selected.front().identity);
        rejects([&] { fixed.commit(0,selected); });
        auto retry=selected;retry.front().identity.attempt_id++;
        check(fixed.commit(0,retry).generation==2);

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
            setenv("CSPARK_QUERY_INTERVAL_TRACE","1",1);
            WallIntervals wall;const auto start=WallIntervals::Clock::now();wall.record("test",start);
            std::ostringstream out;wall.write_json(out);
            check(wall.enabled() && out.str().find("[\"test\",")!=std::string::npos && out.str().find("\"dropped_spans\":0")!=std::string::npos);
            Timing control;control.observe(Timing::TaskPrepare,1);std::ostringstream trace;
            control.write_intervals(trace,0,control.now());check(trace.str().find("\"epoch_ns\":")!=std::string::npos);
            unsetenv("CSPARK_QUERY_INTERVAL_TRACE");
        }
        auto scan = cspark::test::partitioned_scan({"a"}, 2);
        ResultManifest scan_output{{"q",0,0,0},scan.stages[0].operation,{{0,"scan0",0,32},{1,"scan1",0,32}}};
        check(summarize_stage(scan,"q",digest,0,{scan_output}).partitions.at(0).rows == 0);
        scan.stages[0].exchanges.clear();scan.stages[0].tasks[0].output_ports={{0,OutputLayout::Single,1,0,0}};
        scan.stages[0].table_output=TableOutput{0,raw_schema()};scan_output.table_output=true;scan_output.outputs.resize(1);
        rejects([&] { summarize_stage(scan,"q",digest,0,{scan_output}); });
        std::cout << "PASS selected statistics validation, explicit empty partitions, deterministic aggregation and overflow\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
