#include "../schema_fixture.hpp"
#include "../native_task_plan_fixture.hpp"
#include "../plan_task_fixture.hpp"
#include "cspark/native_planning/adaptive.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/master/materialization.hpp"
#include "cspark/master/output_tracker.hpp"
#include "cspark/master/shuffle_manager.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/stage_execution.hpp"
#include "cspark/master/stage_outputs.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <iostream>
#include <stdexcept>
#include <algorithm>
#include <fstream>
#include <tuple>
#include <sstream>
#include <unistd.h>

using namespace cspark;
namespace {
void checked(bool ok,int line) {
    if (!ok) throw std::runtime_error("dataset assertion failed at line "+std::to_string(line));
}
#define check(...) checked((__VA_ARGS__),__LINE__)
template <class F> void rejects_at(F action,int line) {
    bool rejected = false;
    try { action(); } catch (const std::exception &) { rejected = true; }
    checked(rejected,line);
}
#define rejects(...) rejects_at((__VA_ARGS__),__LINE__)
void check_adaptive_revision(const ExecutionPlan &original,const Materialization &source,
    const CoalescedResultPlan &decision,const Materialization *secondary=nullptr,
    const NativeAdaptiveInspector &inspector={}) {
    AdaptivePlanState state(original,decision.query_id,inspector);
    check(state.append(original,source,decision,secondary));
    const auto validated=state.validated_plan();
    MaterializationState installed(original,decision.query_id,decision.original_plan_sha256);
    installed.replace_unstarted_tasks(decision.plan,decision.revised_stages,nullptr,&validated);
}
SelectedTaskOutput tracked(const ResultManifest &manifest) {
    SelectedTaskOutput value{manifest,{}, {{"127.0.0.1",9001},"worker-a","registration-a",2}, {}};
    for (const auto &file:manifest.outputs) {
        const auto key=remote_task_key(manifest.identity)+output_suffix(manifest.operation,file.port,file.partition);
        value.sources.push_back({value.worker.endpoint,key,file.bytes,{"127.0.0.1",9002},"mirror-"+key,InputOrigin::ExchangeOutput});
        value.sha256.push_back(std::string(64,'b'));
    }
    return value;
}
void tracker_contract(const ExecutionPlan &plan,const std::vector<ResultManifest> &manifests) {
    OutputTracker tracker(plan,"q",std::string(64,'a'));
    auto first=tracked(manifests[0]),second=tracked(manifests[1]);
    const auto stage=first.local.identity.stage_id;
    const ProducerPartition ref{stage,first.local.identity.task_id,0,0};
    check(tracker.epoch()==0 && !tracker.ready(stage));
    check(tracker.register_selected(first) && tracker.epoch()==1);
    rejects([&]{tracker.complete(stage);});
    rejects([&]{tracker.block(ref);});
    check(tracker.selected(stage,ref.task_id)->local.identity==first.local.identity);
    ShuffleManager shuffle(plan);
    ShuffleBlockResolver resolver(shuffle,tracker);
    rejects([&]{resolver.block(ref);});
    check(!tracker.register_selected(first) && tracker.epoch()==1);
    auto bad=first;bad.sha256[0]=std::string(64,'c');
    rejects([&]{tracker.register_selected(bad);});
    bad=first;bad.local.identity.query_id="foreign";
    rejects([&]{tracker.register_selected(bad);});
    bad=second;bad.sources.pop_back();rejects([&]{tracker.register_selected(bad);});
    bad=second;bad.sources[0].bytes++;rejects([&]{tracker.register_selected(bad);});
    bad=second;bad.sha256.clear();rejects([&]{tracker.register_selected(bad);});
    check(tracker.selected_count(stage)==1 && tracker.epoch()==1);
    check(tracker.register_selected(second));
    const auto *view=tracker.complete(stage);
    check(view && view->generation==1 && view->blocks.size()==8);
    check(tracker.complete(stage)->generation==1 && tracker.epoch()==2);
    const auto consumer1=tracker.block(ref),consumer2=tracker.block(ref);
    check(consumer1->producer==consumer2->producer && consumer1->source.key==consumer2->source.key &&
        consumer1->sha256==consumer2->sha256 && consumer1->epoch==consumer2->epoch);
    check(consumer1->output.bytes==consumer1->source.bytes && consumer1->source.fallback.port==9002);
    check(tracker.outputs_on_worker(first.worker.endpoint,"worker-a").size()==2 &&
        tracker.outputs_on_worker(first.worker.endpoint,"worker-new").empty());
    // A lost primary does not by itself invalidate a usable mirror.
    check(tracker.ready(stage) && tracker.selected_count(stage)==2);
    rejects([&]{tracker.block({stage,first.local.identity.task_id,0,99});});
    check(!tracker.invalidate({"foreign",stage,0,0}) && tracker.epoch()==2);
    check(tracker.invalidate(first.local.identity) && tracker.epoch()==3 && !tracker.ready(stage));
    check(!tracker.invalidate(first.local.identity) && tracker.epoch()==3);
    check(tracker.selected_count(stage)==1 && tracker.selected(stage,second.local.identity.task_id));
    rejects([&]{tracker.stage_outputs(stage);});
    rejects([&]{tracker.register_selected(first);});
    auto replacement=first;replacement.local.identity.attempt_id++;
    replacement=tracked(replacement.local);replacement.worker.incarnation="worker-new";
    check(tracker.register_selected(replacement) && tracker.epoch()==4);
    check(tracker.complete(stage)->generation==2 && tracker.stage_outputs(stage).size()==2);
    check(!tracker.invalidate(first.local.identity) && tracker.ready(stage) && tracker.epoch()==4);
    check(tracker.block(ref)->source.key!=consumer1->source.key && tracker.block(ref)->epoch>consumer1->epoch);
    check(tracker.outputs_on_worker(first.worker.endpoint,"worker-a").size()==1 &&
        tracker.outputs_on_worker(first.worker.endpoint,"worker-new").size()==1);
    // Rebuild accepts only caller-verified records; runtime generations are not evidence.
    OutputTracker restored(plan,"q",std::string(64,'a'));
    restored.register_selected(replacement);restored.register_selected(second);
    check(restored.complete(stage)->generation==1 && restored.block(ref)->sha256==tracker.block(ref)->sha256);
}



void tracker_table_handoff() {
    auto plan=cspark::test::native_partitioned_scan({"/tmp/source"},1);
    auto &stage=plan.stages[0];stage.exchanges.clear();stage.tasks[0].output_ports={{0,OutputLayout::Single,1,0,0}};stage.table_output=TableOutput{0,raw_schema()};
    OutputTracker tracker(plan,"q",std::string(64,'a'));
    ResultManifest manifest{{"q",stage.id,stage.tasks[0].id,0},TaskOperation::LocalPlan,{{0,"/objects/table",1,30}},true};
    auto value=tracked(manifest);
    auto bad=value;bad.sources[0].bytes++;
    rejects([&]{tracker.register_selected(bad);});
    tracker.register_selected(value);
    check(!tracker.complete(stage.id) && tracker.ready(stage.id) && !tracker.materialization(stage.id));
    check(tracker.stage_outputs(stage.id)[0].sources.size()==1);
    rejects([&]{tracker.block({stage.id,manifest.identity.task_id,0,0});});
}

}
void adaptive_diagnostic_contract() {
    AdaptiveDiagnostics off(false,1);off.record(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled);
    check(off.events().empty() && !off.count(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled));
    AdaptiveDiagnostics zero(true,0);zero.record(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled);
    check(zero.events().empty() && zero.omitted()==1 && zero.count(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled)==1);
    AdaptiveDiagnostics log(true,1);log.context(7,2);
    {AdaptiveDiagnostics::Scope scope(&log,AdaptivePhase::Activation);scope.complete();}
    check(log.events().size()==1 && log.omitted()==1 && log.count(AdaptivePhase::Activation,AdaptiveOutcome::Completed)==1);
    check(log.events()[0].stage==7 && log.events()[0].revision==2);
    rejects([&]{AdaptiveDiagnostics::Scope scope(&log,AdaptivePhase::OutputInstall);throw std::runtime_error("test install failure");});
    check(log.count(AdaptivePhase::OutputInstall,AdaptiveOutcome::Failed)==1 && !log.count(AdaptivePhase::OutputInstall,AdaptiveOutcome::Completed));
    {AdaptiveDiagnostics::Scope scope(&log,AdaptivePhase::Record);}
    check(log.count(AdaptivePhase::Record,AdaptiveOutcome::Stopped)==1);
    std::ostringstream out;log.write(out);check(out.str().find("\"advisory\":true")!=std::string::npos && out.str().find("failed")!=std::string::npos);
}

void native_range_contracts() {
    const Schema data{{1,"k",{},true}},bounds{{1,"lo",{},true},{2,"hi",{},true}},routed{{1,"k",{},true},{2,"bucket",{},false}};
    const auto fragment=[](Schema output,std::vector<NativeTaskSource> sources){NativeTaskFragment f;f.format_version=2;f.engine_version="v2.0.0";f.build_id=native_fragment_build_id;f.payload="range-master-contract";f.sources=std::move(sources);f.output_schema=std::move(output);f.partitioning={NativePartitionScope::RowLocal,{}};return f;};
    ExecutionPlan plan;plan.partition_count=2;plan.partition_rule=PartitionRule::DuckDBHash;plan.result_stage=4;
    PlanStage evaluated;evaluated.id=1;evaluated.native_fragment=fragment(data,{{1,"evaluated",data}});evaluated.exchanges={{1,0,ExchangeKind::Gather,1,0}};
    for(uint32_t id=0;id<2;++id){PlanTask task;task.id=id;PlanInput input;input.file="/tmp/native-range-"+std::to_string(id);task.inputs={input};task.input_ports={{1,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};evaluated.tasks.push_back(task);}plan.stages.push_back(evaluated);
    PlanStage bound;bound.id=2;bound.native_fragment=fragment(bounds,{{2,"bounds-data",data}});bound.native_fragment->format_version=19;bound.native_fragment->partitioning={NativePartitionScope::Single,{}};
    bound.native_fragment->range=NativeRangeContract{NativeRangeRole::Bounds,2,2,0,0,{{0,false,false}}};bound.exchanges={{2,0,ExchangeKind::Broadcast,1,0}};
    PlanTask bt;bt.id=0;for(uint32_t id=0;id<2;++id){PlanInput input;input.producer=ProducerPartition{1,id,0,0};bt.inputs.push_back(input);}bt.input_ports={{2,{0,1},PartitionReadKind::Gather,1}};bt.output_ports={{0,OutputLayout::Single,1,0,0}};bound.tasks={bt};plan.stages.push_back(bound);
    PlanStage route;route.id=3;route.native_fragment=fragment(routed,{{3,"route-data",data},{4,"route-bounds",bounds}});route.native_fragment->format_version=19;route.native_fragment->partitioning={NativePartitionScope::RangeRoute,{}};
    route.native_fragment->range=NativeRangeContract{NativeRangeRole::Route,2,3,4,1,{{0,false,false}}};route.exchanges={{3,0,ExchangeKind::Range,2,2}};
    for(uint32_t id=0;id<2;++id){PlanTask task;task.id=id;PlanInput a,b;a.producer=ProducerPartition{1,id,0,0};b.producer=ProducerPartition{2,0,0,0};task.inputs={a,b};task.input_ports={{3,{0},PartitionReadKind::Narrow,0},{4,{1},PartitionReadKind::Broadcast,2}};task.output_ports={{0,OutputLayout::Range,2,0,2}};route.tasks.push_back(task);}plan.stages.push_back(route);
    PlanStage sort;sort.id=4;sort.native_fragment=fragment(data,{{5,"sort-data",routed}});sort.native_fragment->format_version=19;sort.native_fragment->partitioning={NativePartitionScope::RangeSort,{}};
    sort.native_fragment->range=NativeRangeContract{NativeRangeRole::Sort,2,5,0,1,{{0,false,false}}};
    for(uint32_t bucket=0;bucket<2;++bucket){PlanTask task;task.id=bucket;for(uint32_t id=0;id<2;++id){PlanInput input;input.producer=ProducerPartition{3,id,bucket,0};task.inputs.push_back(input);}task.input_ports={{5,{0,1},PartitionReadKind::Shuffle,3}};task.output_ports={{0,OutputLayout::Single,1,0,0}};sort.tasks.push_back(task);}plan.stages.push_back(sort);
    validate_plan(plan);
    const auto native_bytes=encode_native_task_fragment(*plan.stages.back().native_fragment);
    auto table_plan=plan;const Schema target{{107,"renamed",{},false}};plan_table_output(table_plan,target);
    check(table_plan.stages.back().table_output.has_value() && table_plan.stages.back().table_output->schema==target);
    check(encode_native_task_fragment(*table_plan.stages.back().native_fragment)==native_bytes);
    for(const auto &task:table_plan.stages.back().tasks){const auto spec=plan_task_spec(table_plan,table_plan.stages.back(),task,{"native-range-table",4,task.id,0},"/tmp/native-range-table");check(required_task_protocol(spec)==28 && spec.table_output && spec.table_output->schema==target);}
    auto wrong_target=target;wrong_target[0].type={TypeKind::Varchar};rejects([&]{auto candidate=plan;plan_table_output(candidate,wrong_target);});
    auto bad=plan;bad.stages[3].tasks[0].inputs.pop_back();bad.stages[3].tasks[0].input_ports[0].inputs={0};rejects([&]{validate_plan(bad);});
    bad=plan;bad.stages[3].tasks[0].inputs[0].producer->partition=1;rejects([&]{validate_plan(bad);});
    bad=plan;std::swap(bad.stages[3].tasks[0],bad.stages[3].tasks[1]);rejects([&]{validate_plan(bad);});
    bad=plan;bad.stages[3].native_fragment->range->keys[0].descending=true;rejects([&]{validate_plan(bad);});
    bad=plan;bad.stages[1].native_fragment->range.reset();bad.stages[1].native_fragment->format_version=2;rejects([&]{validate_plan(bad);});
    bad=plan;auto second_bag=evaluated;second_bag.id=5;second_bag.exchanges={{5,0,ExchangeKind::Gather,1,0}};bad.stages.insert(bad.stages.begin()+1,second_bag);
    for(auto &input:bad.stages[2].tasks[0].inputs)input.producer->stage_id=5;bad.stages[2].tasks[0].input_ports[0].exchange=5;rejects([&]{validate_plan(bad);});
}
void native_adaptive_contracts() {
    const Schema schema{{1,"k",{},true},{2,"v",{},true}};
    ExecutionPlan plan;plan.partition_count=4;plan.partition_rule=PartitionRule::DuckDBHash;plan.result_stage=3;
    for(uint32_t side=1;side<=2;++side) {
        NativeTaskFragment fragment;fragment.format_version=2;fragment.engine_version="v2.0.0";fragment.build_id=native_fragment_build_id;
        fragment.payload="master-value-fixture";fragment.sources={{side,"source-"+std::to_string(side),schema}};fragment.output_schema=schema;
        fragment.partitioning={NativePartitionScope::RowLocal,{}};
        PlanStage stage;stage.id=side;stage.native_fragment=fragment;stage.exchanges={{side,0,ExchangeKind::Hash,4,1}};
        for(uint32_t id=0;id<2;++id) {
            PlanTask task;task.id=id;PlanInput input;input.file="/tmp/native-adaptive-"+std::to_string(side)+"-"+std::to_string(id);task.inputs={input};
            task.input_ports={{side,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Hash,4,0,1}};stage.tasks.push_back(std::move(task));
        }plan.stages.push_back(std::move(stage));
    }
    auto fragment=*plan.stages[0].native_fragment;fragment.sources.push_back(plan.stages[1].native_fragment->sources[0]);
    fragment.partitioning={NativePartitionScope::HashJoin,{{1,1},{2,1}}};PlanStage join;join.id=3;join.native_fragment=fragment;
    for(uint32_t bucket=0;bucket<4;++bucket) {
        PlanTask task;task.id=bucket;
        for(uint32_t side=1;side<=2;++side) {
            PlanInputPort port;port.port=side;port.kind=PartitionReadKind::Shuffle;port.exchange=side;
            for(uint32_t id=0;id<2;++id){PlanInput input;input.producer=ProducerPartition{side,id,bucket,0};port.inputs.push_back(task.inputs.size());task.inputs.push_back(input);}
            task.input_ports.push_back(std::move(port));
        }task.output_ports={{0,OutputLayout::Single,1,0,0}};join.tasks.push_back(std::move(task));
    }plan.stages.push_back(std::move(join));validate_plan(plan);
    // This unit supplies trusted graph facts; fixed-kernel inspection is independently tested.
    NativeAdaptiveInspector inspector=[](const NativeTaskFragment &input)->std::optional<NativeAdaptiveJoinProof>{
        NativeAdaptiveJoinProof proof;proof.probe_port=1;proof.build_port=2;proof.probe_key={1,1};proof.build_key={2,1};
        proof.broadcast_fragment=input;proof.broadcast_fragment.format_version=17;proof.broadcast_fragment.join_keys=true;
        proof.broadcast_fragment.partitioning={NativePartitionScope::BroadcastJoin,input.partitioning.keys,NativeBroadcastJoin{2,1}};
        proof.skew_fragment=input;proof.skew_fragment.format_version=18;proof.skew_fragment.join_keys=true;
        proof.skew_fragment.partitioning={NativePartitionScope::SkewJoin,input.partitioning.keys,{}};return proof;
    };
    namespace fs=std::filesystem;const auto dir=fs::temp_directory_path()/("cspark-native-aqe-unit-"+std::to_string(getpid()));fs::create_directories(dir);
    struct Cleanup{fs::path path;~Cleanup(){std::error_code error;fs::remove_all(path,error);}} cleanup{dir};
    save_plan(dir/"execution.plan",plan,"native-aqe");const auto digest=fingerprint_local_file(dir/"execution.plan").sha256;
    std::vector<Materialization> views;
    for(uint32_t side=1;side<=2;++side) {
        std::vector<ResultManifest> manifests;
        for(const auto &task:plan.stages[side-1].tasks) {
            ResultManifest manifest{{"native-aqe",side,task.id,0},TaskOperation::LocalPlan,{}};
            for(uint32_t bucket=0;bucket<4;++bucket)manifest.outputs.push_back({bucket,"/tmp/native-aqe-block-"+std::to_string(side)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),5,10,0});
            manifests.push_back(manifest);
        }MaterializationState state(plan,"native-aqe",digest);views.push_back(state.commit(side,manifests));
    }
    check(!coalesce_join_partitions(plan,3,views[0],views[1]));
    check(!coalesce_stage_partitions(plan,3,views[0]));
    const auto coalesced=coalesce_join_partitions(plan,3,views[0],views[1],1000,inspector);
    check(coalesced && coalesced->plan.stages.back().tasks.size()==1);
    check(encode_native_task_fragment(*coalesced->plan.stages.back().native_fragment)==encode_native_task_fragment(fragment));
    check(coalesced->secondary_source && coalesced->secondary_source->selected == views[1].statistics.selected);
    rejects([&] { check_adaptive_revision(plan,views[0],*coalesced,nullptr,inspector); });
    auto wrong_binding = *coalesced; ++wrong_binding.secondary_source->generation;
    rejects([&] { check_adaptive_revision(plan,views[0],wrong_binding,&views[1],inspector); });
    check_adaptive_revision(plan,views[0],*coalesced,&views[1],inspector);
    check(!coalesce_join_partitions(plan, 3, views[0], views[1], 1, inspector));
    auto bad = views[1]; bad.statistics.port_partitions.begin()->second.stored_bytes++;
    rejects([&] { coalesce_join_partitions(plan, 3, views[0], bad, 1000, inspector); });
    bad = views[1]; bad.blocks.pop_back();
    rejects([&] { coalesce_join_partitions(plan, 3, views[0], bad, 1000, inspector); });
    bad = views[1]; bad.statistics.plan_sha256 = std::string(64, 'b');
    rejects([&] { coalesce_join_partitions(plan, 3, views[0], bad, 1000, inspector); });
    auto mispaired = plan;
    auto &j = *std::find_if(mispaired.stages.begin(), mispaired.stages.end(), [&](const auto &s) { return s.id == 3; });
    const auto right_port = j.tasks[0].input_ports[1].port;
    const auto &a = *std::find_if(j.tasks[0].input_ports.begin(), j.tasks[0].input_ports.end(), [&](const auto &p) { return p.port == right_port; });
    const auto &b = *std::find_if(j.tasks[1].input_ports.begin(), j.tasks[1].input_ports.end(), [&](const auto &p) { return p.port == right_port; });
    check(a.inputs.size() == b.inputs.size());
    for (size_t i = 0; i < a.inputs.size(); ++i) std::swap(j.tasks[0].inputs[a.inputs[i]], j.tasks[1].inputs[b.inputs[i]]);
    // Native Join ownership rejects mismatched buckets before considering AQE.
    rejects([&] { coalesce_join_partitions(mispaired, 3, views[0], views[1], 1000, inspector); });
    const auto broadcast=broadcast_join_partitions(plan,3,views[0],views[1],1000,inspector);check(broadcast && broadcast->broadcast_right);
    check(broadcast->plan.stages[0].exchanges[0].kind==ExchangeKind::Hash && broadcast->plan.stages[1].exchanges[0].kind==ExchangeKind::Hash);
    check(broadcast->task_groups.size() == plan.stages.back().tasks.size() &&
        broadcast->revised_stages == std::vector<uint32_t>{3});
    check(!broadcast_join_partitions(plan, 3, views[0], views[1], 1, inspector));
    const auto switched = std::find_if(broadcast->plan.stages.begin(), broadcast->plan.stages.end(), [&](const auto &s) { return s.id == 3; });
    for (size_t i = 0; i < switched->tasks.size(); ++i) {
        const auto &task = switched->tasks[i];
        check(task.id == plan.stages.back().tasks[i].id && task.input_ports[0].kind == PartitionReadKind::Narrow &&
            task.input_ports[0].exchange == 0 &&
            task.input_ports[1].kind == PartitionReadKind::Broadcast && task.input_ports[1].inputs.size() == views[1].blocks.size());
        for (auto index : task.input_ports[0].inputs)
            check(task.inputs[index].producer->partition == i);
    }
    auto partial_broadcast = broadcast->plan;
    auto &partial_join = *std::find_if(partial_broadcast.stages.begin(), partial_broadcast.stages.end(), [&](const auto &s) { return s.id == 3; });
    partial_join.tasks[0].input_ports[1].inputs.pop_back();
    rejects([&] { validate_plan(partial_broadcast); });
    // Reusing the Join proof within one decision must preserve the standalone
    // rule order for every policy combination, including rejected candidates.
    for (unsigned mask = 0; mask < 8; ++mask) {
        AdaptiveOptimizationOptions options;
        options.skew = mask & 1; options.broadcast = mask & 2; options.coalesce = mask & 4;
        std::optional<CoalescedResultPlan> expected;
        if (options.skew) expected = split_skew_join_with_consumers(plan, 3, views[0], views[1], 64 * 1024 * 1024, inspector);
        if (!expected && options.broadcast) expected = broadcast_join_partitions(plan, 3, views[0], views[1], 8 * 1024 * 1024, inspector);
        if (!expected && options.coalesce) expected = coalesce_join_partitions(plan, 3, views[0], views[1], 64 * 1024 * 1024, inspector);
        const auto actual = select_adaptive_plan(plan, 3, views[0], &views[1], options, nullptr, inspector);
        check(bool(actual) == bool(expected));
        if (actual) {
            check(encode_plan(actual->plan, "adaptive") == encode_plan(expected->plan, "adaptive"));
            check(actual->task_groups == expected->task_groups && actual->revised_stages == expected->revised_stages);
            check(actual->broadcast_right == expected->broadcast_right);
        }
    }
    // No proof survives the call: a new selected Attempt or malformed plan is
    // checked even immediately after a successful decision for the same Stage.
    auto changed_view = views[1];
    changed_view.blocks.front().producer.attempt_id++;
    rejects([&] { select_adaptive_plan(plan, 3, views[0], &changed_view, {}, nullptr, inspector); });
    auto changed_plan = plan; changed_plan.stages.push_back(plan.stages.front());
    rejects([&] { select_adaptive_plan(changed_plan, 3, views[0], &views[1], {}, nullptr, inspector); });
    AdaptiveOptimizationOptions policy;
    policy.skew=false;policy.coalesce=false;
    AdaptiveDecisionDiagnostic diagnostic;
    const auto observed=select_adaptive_plan(plan,3,views[0],&views[1],policy,&diagnostic,inspector);
    check(observed->broadcast_right && diagnostic.stage==3 && diagnostic.paired);
    check(diagnostic.candidates[0]==AdaptiveCandidateResult::Disabled && diagnostic.candidates[1]==AdaptiveCandidateResult::Selected && diagnostic.candidates[2]==AdaptiveCandidateResult::Disabled);
    check(encode_plan(observed->plan,"adaptive")==encode_plan(select_adaptive_plan(plan,3,views[0],&views[1],policy,nullptr,inspector)->plan,"adaptive"));
    policy.coalesce=true;select_adaptive_plan(plan,3,views[0],&views[1],policy,&diagnostic,inspector);
    check(diagnostic.candidates[2]==AdaptiveCandidateResult::NotReached);policy.coalesce=false;
    set_adaptive_rule(policy,"broadcast",false);
    check(!select_adaptive_plan(plan,3,views[0],&views[1],policy,&diagnostic,inspector));
    check(std::all_of(diagnostic.candidates.begin(),diagnostic.candidates.end(),[](auto r){return r==AdaptiveCandidateResult::Disabled;}));
    set_adaptive_rule(policy,"coalesce",true);
    const auto only_coalesce=select_adaptive_plan(plan,3,views[0],&views[1],policy,&diagnostic,inspector);
    check(diagnostic.candidates[2]==AdaptiveCandidateResult::Selected);
    check(only_coalesce && !only_coalesce->broadcast_right && only_coalesce->plan.stages.back().tasks.size()<plan.stages.back().tasks.size());
    rejects([&]{set_adaptive_rule(policy,"unknown",true);});
    AdaptiveOptimizationOptions options;check(select_adaptive_plan(plan,3,views[0],&views[1],options,nullptr,inspector).has_value()); // Default policy can inspect native skew and keep its existing thresholds.
    auto bad_inspector=[&](const NativeTaskFragment &input){auto proof=inspector(input);proof->broadcast_fragment.payload="changed";return proof;};
    rejects([&]{coalesce_join_partitions(plan,3,views[0],views[1],1000,bad_inspector);});
    AdaptivePlanState live(plan,"native-aqe",inspector);check(live.append(plan,views[0],*broadcast,&views[1]));
    check_adaptive_revision(plan,views[0],*broadcast,&views[1],inspector);
    AdaptivePlanState uninspected(plan,"native-aqe");
    rejects([&]{uninspected.append(plan,views[0],*broadcast,&views[1]);});
    auto stale=views[0];stale.generation=0;rejects([&]{coalesce_join_partitions(plan,3,stale,views[1],1000,inspector);});
    std::vector<Materialization> skew_views;
    for(uint32_t side=1;side<=2;++side) {
        std::vector<ResultManifest> manifests;
        for(const auto &task:plan.stages[side-1].tasks) {
            ResultManifest manifest{{"native-aqe",side,task.id,0},TaskOperation::LocalPlan,{}};
            for(uint32_t bucket=0;bucket<4;++bucket)manifest.outputs.push_back({bucket,"/tmp/native-skew-"+std::to_string(side)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),5,bucket?10ULL:1000ULL,0});
            manifests.push_back(manifest);
        }
        MaterializationState state(plan,"native-aqe",digest);skew_views.push_back(state.commit(side,manifests));
    }
    check(!split_paired_skew_join_partitions(plan,3,skew_views[0],skew_views[1],10));
    const auto skew=split_paired_skew_join_partitions(plan,3,skew_views[0],skew_views[1],10,inspector);
    check(skew && skew->skew_pair && skew->plan.stages.back().tasks.size()==7);
    check(skew->plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::SkewJoin);
    auto missing_pair=skew->plan;
    missing_pair.stages.back().tasks.erase(missing_pair.stages.back().tasks.begin()+1);
    rejects([&]{validate_plan(missing_pair);}); // Both port unions remain complete; one Cartesian pair is absent.
    auto overlapping=skew->plan;
    auto &overlap_task=overlapping.stages.back().tasks[1];
    const auto &first_pair=overlapping.stages.back().tasks[0];
    overlap_task.inputs[overlap_task.input_ports[1].inputs[0]]=first_pair.inputs[first_pair.input_ports[1].inputs[0]];
    rejects([&]{validate_plan(overlapping);});
    auto left_overlap=skew->plan;
    auto &left_task=left_overlap.stages.back().tasks[2];
    left_task.inputs[left_task.input_ports[0].inputs[0]]=first_pair.inputs[first_pair.input_ports[0].inputs[0]];
    rejects([&]{validate_plan(left_overlap);});

    auto mixed_bucket=skew->plan;
    mixed_bucket.stages.back().tasks[0].inputs[0].producer->partition=1;
    rejects([&]{validate_plan(mixed_bucket);});
    auto ordinary_scope=skew->plan;
    ordinary_scope.stages.back().native_fragment->partitioning.scope=NativePartitionScope::HashJoin;
    rejects([&]{validate_plan(ordinary_scope);});

    const auto one_side=split_skew_join_partitions(plan,3,skew_views[0],skew_views[1],10,inspector);
    check(one_side && one_side->skew_left && one_side->plan.stages.back().tasks.size()==5);
    check(split_skew_join_with_consumers(plan,3,skew_views[0],skew_views[1],10,inspector).has_value());
    auto bad_skew=[&](const NativeTaskFragment &input){auto proof=inspector(input);proof->skew_fragment.output_schema[0].name="changed";return proof;};
    rejects([&]{split_paired_skew_join_partitions(plan,3,skew_views[0],skew_views[1],10,bad_skew);});
    const auto skew_dir=dir/"skew";fs::create_directories(skew_dir);save_plan(skew_dir/"execution.plan",plan,"native-aqe");
    AdaptivePlanState skew_live(plan,"native-aqe",inspector);check(skew_live.append(plan,skew_views[0],*skew,&skew_views[1]));
    check_adaptive_revision(plan,skew_views[0],*skew,&skew_views[1],inspector);
    rejects([&]{uninspected.append(plan,skew_views[0],*skew,&skew_views[1]);});

}


int main() {
    try {


        check(coalesce_shuffle_boundaries({10,0,90,20,0},100,0) == std::vector<uint32_t>({0,3,5}));
        check(coalesce_shuffle_boundaries({0,0,0},100,0) == std::vector<uint32_t>({0,3}));
        check(coalesce_shuffle_boundaries({100,110,100},100,0) == std::vector<uint32_t>({0,1,2,3}));
        check(coalesce_shuffle_boundaries({64,1,64},64,2) == std::vector<uint32_t>({0,1,3}));
        check(coalesce_shuffle_boundaries({64,1},64,2) == std::vector<uint32_t>({0,2}));
        rejects([&] { coalesce_shuffle_boundaries({1},0,0); });
        adaptive_diagnostic_contract();
        native_adaptive_contracts();
        native_range_contracts();
        tracker_table_handoff();
        const Schema schema{{1, "key", {}, true}, {2, "value", {}, true}};
        const std::vector<PlanInput> inputs{{"/tmp/source-a.parquet", {}}, {"/tmp/source-b.parquet", {}}};
        ExecutionPlan coalesced_plan;coalesced_plan.partition_count=4;coalesced_plan.result_stage=11;
        const TableDefinition source({inputs[0].file,inputs[1].file},schema);
        const auto fragment=cspark::test::fixed_task_fragment(
            cspark::test::scan_query_fixture("coalesced_input",source),{{"coalesced_input",source}});
        check(fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.sources.size()==1);
        const auto input_port=fragment.sources.front().port;
        PlanStage map;map.id=7;map.native_fragment=fragment;map.exchanges={{1,0,ExchangeKind::Hash,4,1}};
        for(uint32_t i=0;i<inputs.size();++i) {
            auto task=cspark::test::source_task(i,{inputs[i]},{0,OutputLayout::Hash,4,0,1});
            task.input_ports.front().port=input_port;map.tasks.push_back(std::move(task));
        }
        PlanStage merge;merge.id=11;merge.native_fragment=fragment;
        for(uint32_t i=0;i<2;++i) {
            PlanTask task;task.id=i;PlanInputPort port;port.port=input_port;port.kind=PartitionReadKind::Shuffle;port.exchange=1;
            for(uint32_t producer=0;producer<2;++producer)for(uint32_t bucket:{i,i+2}) {
                port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));task.inputs.push_back({{},ProducerPartition{7,producer,bucket,0}});
            }
            task.input_ports={port};task.output_ports={{0,OutputLayout::Single,1,0,0}};merge.tasks.push_back(task);
        }
        coalesced_plan.stages={map,merge};validate_plan(coalesced_plan);
        check(encode_plan(decode_plan(encode_plan(coalesced_plan,"q"),"q"),"q")==encode_plan(coalesced_plan,"q"));
        auto split=coalesced_plan;std::swap(split.stages[1].tasks[0].inputs[0],split.stages[1].tasks[1].inputs[0]);
        rejects([&]{validate_plan(split);});
        auto incomplete=coalesced_plan;incomplete.stages[1].tasks[0].inputs.pop_back();
        rejects([&]{validate_plan(incomplete);});
        MaterializationState runtime(coalesced_plan, "q", std::string(64, 'a'));
        std::vector<ResultManifest> selected;
        for (uint32_t task = 0; task < 2; ++task) {
            ResultManifest manifest{{"q", 7, task, 0}, TaskOperation::LocalPlan, {}};
            for (uint32_t bucket = 0; bucket < 4; ++bucket)
                manifest.outputs.push_back({bucket, "/tmp/map-" + std::to_string(task) + "-" + std::to_string(bucket), bucket, 10});
            selected.push_back(manifest);
        }
        tracker_contract(coalesced_plan,selected);
        check(!runtime.ready(7));
        const auto &materialized = runtime.commit(7, selected);
        check(materialized.generation == 1 && materialized.blocks.size() == 8 &&
            materialized.statistics.port_partitions.at({0,3}).rows == 6);
        check(runtime.commit(7, selected).generation == 1);
        auto changed = selected; changed[0].outputs[0].bytes++;
        rejects([&] { runtime.commit(7, changed); });
        auto duplicate = selected; duplicate[1] = selected[0];
        rejects([&] { runtime.commit(7, duplicate); });
        check(runtime.ready(7)->generation == 1);
        check(!runtime.invalidate({"q", 7, 0, 9}));
        check(runtime.invalidate(selected[0].identity) && !runtime.ready(7));
        rejects([&] { runtime.commit(7, selected); });
        selected[0].identity.attempt_id = 1;
        check(runtime.commit(7, selected).generation == 2);
        check(!runtime.invalidate({"q", 7, 0, 0}));
        std::cout << "PASS materialization, output tracking, source partitions and adaptive contracts\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
