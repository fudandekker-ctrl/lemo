#include "cspark/master/planning.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/master/relational_planning.hpp"
#include "cspark/plan/dataset.hpp"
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
SelectedTaskOutput tracked(const ResultManifest &manifest) {
    SelectedTaskOutput value{manifest,{}, {}, {{"127.0.0.1",9001},"worker-a","registration-a",2}, {}};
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
    check(tracker.block(ref,false)->producer==first.local.identity);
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

void tracker_ports() {
    const Schema schema{{1,"key",{},true}};
    LocalPlan local;local.inputs={{3,schema}};
    LocalPlanNode scan;scan.id=0;scan.input_port=3;scan.schema=schema;
    local.nodes={scan};local.outputs={{5,0,true},{9,0,true},{11,0,true}};
    PlanStage stage;stage.id=0;stage.operation=TaskOperation::LocalPlan;stage.local_plan=local;
    PlanTask task;task.id=0;task.inputs={{"/tmp/source",{},{},false}};task.input_ports={{3,{0}}};
    task.output_ports={{5,OutputLayout::Hash,2,0,1},{9,OutputLayout::Single,1,0,0},{11,OutputLayout::Single,1,0,0}};
    stage.tasks={task};stage.exchanges={{1,5,ExchangeKind::Hash,2,1},{2,9,ExchangeKind::Gather,1,0},{3,11,ExchangeKind::Broadcast,1,0}};ExecutionPlan plan;plan.stages={stage};plan.result_port=9;
    OutputTracker tracker(plan,"q",std::string(64,'a'));
    ResultManifest manifest{{"q",0,0,0},TaskOperation::LocalPlan,
        {{0,"/tmp/port-5-0",0,12,5},{1,"/tmp/port-5-1",3,30,5},{0,"/tmp/port-9-0",3,28,9},{0,"/tmp/port-11-0",3,28,11}}};
    auto output=tracked(manifest),bad=output;bad.local.outputs.pop_back();bad.sources.pop_back();bad.sha256.pop_back();
    rejects([&]{tracker.register_selected(bad);});
    check(tracker.selected_count(0)==0 && tracker.epoch()==0);
    tracker.register_selected(output);const auto *view=tracker.complete(0);
    check(view->statistics.port_partitions.at({5,0}).rows==0 &&
        view->statistics.port_partitions.at({5,1}).rows==3 &&
        view->statistics.port_partitions.at({9,0}).stored_bytes==28);
    check(tracker.block({0,0,0,5})->output.rows==0 && tracker.block({0,0,0,9})->output.rows==3);
    check(tracker.block({0,0,0,5})->source.key!=tracker.block({0,0,0,9})->source.key &&
        tracker.block({0,0,0,11})->output.port==11);
    ShuffleManager shuffle(plan);
    ShuffleBlockResolver resolver(shuffle,tracker);
    check(shuffle.exchange(1).kind==ExchangeKind::Hash && shuffle.exchange(2).kind==ExchangeKind::Gather &&
        shuffle.exchange(3).kind==ExchangeKind::Broadcast);
    const auto range=resolver.range(1,{0},{1,0});
    check(range.size()==2 && range[0].output.partition==1 && range[1].output.rows==0);
    check(resolver.range(2,{0},{0})[0].output.port==9 && resolver.range(3,{0},{0})[0].output.port==11);
    check(resolver.range(1,{},{}).empty());
    rejects([&]{resolver.range(1,{0,0},{0});});
    rejects([&]{resolver.range(1,{9},{0});});
    rejects([&]{resolver.range(1,{0},{2});});
    rejects([&]{resolver.range(2,{0},{1});});
    rejects([&]{resolver.range(3,{},{0});});
    rejects([&]{shuffle.exchange(99);});
    rejects([&]{shuffle.release();});
    shuffle.retire();
    rejects([&]{resolver.block({0,0,0,5});});
    shuffle.release();shuffle.release();
    check(shuffle.state()==ShuffleManager::State::Released);
    rejects([&]{shuffle.exchange(1);});
    check(tracker.ready(0)); // Manager release never substitutes for Attempt selection/invalidations.
    check(tracker.invalidate(manifest.identity) && tracker.selected_count(0)==0);
    check(!tracker.block({0,0,0,5},false) && !tracker.block({0,0,0,9},false));
}

void tracker_table_handoff() {
    auto plan=cspark::legacy::scan_plan({"/tmp/source"},1);
    auto &stage=plan.stages[0];stage.operation=TaskOperation::WriteTable;
    OutputTracker tracker(plan,"q",std::string(64,'a'));
    ResultManifest manifest{{"q",stage.id,stage.tasks[0].id,0},TaskOperation::WriteTable,{{0,"/objects/table",1,30}}};
    auto value=tracked(manifest);value.sources.clear();
    value.publication=PublishedTableOutput{manifest.identity,{{"127.0.0.1",9003},"request","s3://bucket/table"},
        1,30,value.sha256[0],value.worker.endpoint,value.worker.incarnation};
    auto bad=value;bad.publication->identity.attempt_id++;
    rejects([&]{tracker.register_selected(bad);});
    tracker.register_selected(value);
    check(!tracker.complete(stage.id) && tracker.ready(stage.id) && !tracker.materialization(stage.id));
    check(tracker.stage_outputs(stage.id)[0].publication.has_value());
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
void adaptive_coalescing() {
    auto plan = aggregate_plan({"/tmp/adaptive-a.parquet", "/tmp/adaptive-b.parquet"}, 4);
    // Exercise actual rowwise successors rather than assuming the normal SUM
    // lowering manufactures redundant Project Stages after its final aggregate.
    for(unsigned step=0;step<2;++step) {
        const auto parent=*std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
        PlanStage pass;pass.operation=TaskOperation::LocalPlan;
        for(const auto &s:plan.stages)pass.id=std::max(pass.id,s.id+1);
        const auto schema=stage_output_schema(parent,plan.result_port);
        LocalPlanNode input;input.kind=LocalNodeKind::Input;input.schema=schema;
        pass.local_plan=LocalPlan{1,{{0,schema}},{input},{{0,0,true}}};
        for(const auto &task:parent.tasks) {
            PlanTask next;next.id=task.id;
            PlanInput reference;reference.producer=ProducerPartition{parent.id,task.id,0,plan.result_port};
            next.inputs={reference};next.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
            next.output_ports={{0,OutputLayout::Single,1,0,0}};pass.tasks.push_back(std::move(next));
        }
        plan.result_stage=pass.id;plan.result_port=0;plan.stages.push_back(std::move(pass));
    }
    const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &stage) { return stage.id == plan.result_stage; });
    const auto parent_id = sink->tasks[0].inputs[0].producer->stage_id;
    const auto parent = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &stage) {
        return stage.id == parent_id;
    });
    check(parent != plan.stages.end());
    std::vector<ResultManifest> manifests;
    for (const auto &task : parent->tasks) {
        ResultManifest manifest{{"adaptive", parent->id, task.id, 0}, parent->operation, {}};
        for (const auto &port : task.output_ports) for (uint32_t bucket = 0; bucket < port.buckets; ++bucket)
            manifest.outputs.push_back({bucket, "/tmp/adaptive-" + std::to_string(task.id) + "-" + std::to_string(port.port) + "-" + std::to_string(bucket),
                5, 10, port.port});
        manifests.push_back(manifest);
    }
    namespace fs = std::filesystem;
    const auto directory = fs::temp_directory_path() / ("cspark-coalescing-" + std::to_string(getpid()));
    fs::create_directories(directory);
    struct Cleanup { fs::path path; ~Cleanup() { std::error_code error; fs::remove_all(path, error); } } cleanup{directory};
    save_plan(directory / "execution.plan", plan, "adaptive");
    MaterializationState runtime(plan, "adaptive", fingerprint_local_file(directory / "execution.plan").sha256);
    const auto &materialized = runtime.commit(parent->id, manifests);
    const auto decision = coalesce_result_partitions(plan, materialized, 25);
    check(decision && decision->producer_generation == 1 && decision->selected == materialized.statistics.selected &&
        decision->task_groups.size() == 2 && decision->task_groups[0].size() == 2 && decision->task_groups[1].size() == 2);
    // A task-local candidate set is not a bag-preserving coalescing contract.
    auto top_k_plan=plan;
    auto &candidate_stage=*std::find_if(top_k_plan.stages.begin(),top_k_plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
    auto &candidate_fragment=*candidate_stage.local_plan;candidate_fragment.version=24;
    LocalPlanNode candidate;candidate.kind=LocalNodeKind::LocalTopK;candidate.id=0;
    for(const auto &n:candidate_fragment.nodes)candidate.id=std::max(candidate.id,n.id+1);
    candidate.children={candidate_fragment.outputs.front().node};candidate.schema=stage_output_schema(candidate_stage,plan.result_port);candidate.limit=2;
    const auto &key=candidate.schema.front();candidate.sort_keys={{std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,key.type,key.nullable,0,key.id,{},key.name,0,{}}),false,false}};
    candidate_fragment.outputs.front().node=candidate.id;candidate_fragment.nodes.push_back(candidate);
    validate_plan(top_k_plan);check(!coalesce_result_partitions(top_k_plan,materialized,25));
    // An unchanged producer's override is independent of the merged consumer
    // domain. A consumer override still requires a separate fragment proof.
    auto producer_override = plan;
    auto &producer_stage = *std::find_if(producer_override.stages.begin(), producer_override.stages.end(),
        [&](const auto &s) { return s.id == parent_id; });
    auto fragment = *producer_stage.local_plan;
    LocalPlanNode identity;
    identity.kind = LocalNodeKind::Project;
    for (const auto &n : fragment.nodes) identity.id = std::max(identity.id, n.id + 1);
    identity.children = {fragment.outputs.front().node};
    identity.schema = stage_output_schema(producer_stage, plan.result_port);
    for (const auto &field : identity.schema)
        identity.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Column, field.type, field.nullable, 0, field.id, {}, field.name, 0, {}}));
    fragment.outputs.front().node = identity.id;
    fragment.nodes.push_back(std::move(identity));
    producer_stage.tasks.front().local_plan = std::move(fragment);
    const auto override_decision = coalesce_result_partitions(producer_override, materialized, 25);
    check(override_decision && override_decision->task_groups == decision->task_groups);
    check(encode_local_plan(*std::find_if(override_decision->plan.stages.begin(), override_decision->plan.stages.end(),
        [&](const auto &s) { return s.id == parent_id; })->tasks.front().local_plan) ==
        encode_local_plan(*producer_stage.tasks.front().local_plan));
    auto consumer_override = plan;
    auto &consumer_stage = *std::find_if(consumer_override.stages.begin(), consumer_override.stages.end(),
        [&](const auto &s) { return s.id == plan.result_stage; });
    consumer_stage.tasks.front().local_plan = consumer_stage.local_plan;
    check(!coalesce_result_partitions(consumer_override, materialized, 25));
    const auto saved = encode_plan(decision->plan, "adaptive");
    check(encode_plan(decode_plan(saved, "adaptive"), "adaptive") == saved);
    save_coalesced_result_plan(directory, plan, materialized, *decision);
    std::vector<AttemptCheckpoint> receipts;
    for (const auto &manifest : manifests) {
        AttemptCheckpoint receipt; receipt.identity = manifest.identity; receipt.selected = manifest;
        receipts.push_back(std::move(receipt));
    }
    const auto override_directory = directory / "producer-override";
    fs::create_directories(override_directory);
    save_plan(override_directory / "execution.plan", producer_override, "adaptive");
    MaterializationState override_runtime(producer_override, "adaptive",
        fingerprint_local_file(override_directory / "execution.plan").sha256);
    const auto &override_view = override_runtime.commit(parent_id, manifests);
    const auto replayable = coalesce_result_partitions(producer_override, override_view, 25);
    check(replayable.has_value());
    save_coalesced_result_plan(override_directory, producer_override, override_view, *replayable);
    const auto replayed = load_coalesced_result_plan(override_directory, producer_override, "adaptive", receipts);
    check(replayed && encode_plan(*replayed, "adaptive") == encode_plan(replayable->plan, "adaptive"));
    const auto restored = load_coalesced_result_plan(directory, plan, "adaptive", receipts);
    check(restored && encode_plan(*restored, "adaptive") == saved);
    auto missing_receipt = receipts; missing_receipt.pop_back();
    rejects([&] { load_coalesced_result_plan(directory, plan, "adaptive", missing_receipt); });
    receipts[0].invalidated = true; // Historical proof is not authorization to reuse current outputs.
    check(load_coalesced_result_plan(directory, plan, "adaptive", receipts).has_value());
    fs::permissions(directory/"result-coalescing.plan",fs::perms::owner_write,fs::perm_options::add);
    { std::ofstream file(directory / "result-coalescing.plan", std::ios::app); file << "trailing";check(bool(file)); }
    rejects([&] { load_coalesced_result_plan(directory, plan, "adaptive", receipts); });
    AqeTelemetry activation_observed(true);
    runtime.replace_unstarted_tasks(decision->plan, decision->revised_stages, &activation_observed);
    check(activation_observed.metrics()[AqeTelemetry::ContractEncodeCompare].calls == 1);
    check(runtime.ready(parent->id) != nullptr);
    check(!coalesce_result_partitions(plan, materialized, 1));
    auto bad = materialized; bad.statistics.port_partitions.begin()->second.stored_bytes++;
    rejects([&] { coalesce_result_partitions(plan, bad, 25); });
    bad = materialized; bad.blocks.pop_back();
    rejects([&] { coalesce_result_partitions(plan, bad, 25); });
    bad = materialized; bad.generation = 0;
    rejects([&] { coalesce_result_partitions(plan, bad, 25); });
    const auto consumer = std::find_if(plan.stages.begin(), plan.stages.end(), [](const auto &s) {
        return !s.tasks.empty() && !s.tasks[0].input_ports.empty() && s.tasks[0].input_ports[0].kind == PartitionReadKind::Shuffle;
    });
    check(consumer != plan.stages.end());
    const auto upstream_id = consumer->tasks[0].inputs[0].producer->stage_id;
    const auto upstream = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == upstream_id; });
    std::vector<ResultManifest> map_outputs;
    for (const auto &task : upstream->tasks) {
        ResultManifest manifest{{"adaptive", upstream_id, task.id, 0}, upstream->operation, {}};
        for (const auto &port : task.output_ports) for (uint32_t bucket = 0; bucket < port.buckets; ++bucket)
            manifest.outputs.push_back({bucket, "/tmp/partial-"+std::to_string(task.id)+"-"+std::to_string(port.port)+"-"+std::to_string(bucket), 5, 10, port.port});
        map_outputs.push_back(std::move(manifest));
    }
    MaterializationState early(plan, "adaptive", fingerprint_local_file(directory / "execution.plan").sha256);
    const auto &map_view = early.commit(upstream_id, map_outputs);
    AdaptiveDecisionDiagnostic unary;select_adaptive_plan(plan,consumer->id,map_view,nullptr,{},&unary);
    check(!unary.paired && unary.candidates[0]==AdaptiveCandidateResult::NotApplicable && unary.candidates[1]==AdaptiveCandidateResult::NotApplicable);
    const auto chain = coalesce_stage_partitions(plan, consumer->id, map_view, upstream->tasks.size()*20+1);
    check(chain && chain->consumer_stage == consumer->id && chain->revised_stages.size() >= 2);
    auto downstream_override = plan;
    auto &downstream = *std::find_if(downstream_override.stages.begin(), downstream_override.stages.end(),
        [&](const auto &s) { return s.id == plan.result_stage; });
    downstream.tasks.front().local_plan = downstream.local_plan;
    check(!coalesce_stage_partitions(downstream_override, consumer->id, map_view, upstream->tasks.size()*20+1));

    for (auto id : chain->revised_stages) {
        const auto revised = std::find_if(chain->plan.stages.begin(), chain->plan.stages.end(), [&](const auto &s) { return s.id == id; });
        check(revised->tasks.size() == 2);
        if (id != consumer->id) for (const auto &task : revised->tasks) check(task.inputs.size() == 1);
    }
    early.replace_unstarted_tasks(chain->plan, chain->revised_stages);
    check(early.ready(upstream_id) != nullptr);
    rejects([&] { runtime.replace_unstarted_tasks(chain->plan, chain->revised_stages, &activation_observed); });
    check(activation_observed.metrics()[AqeTelemetry::ExpectedBuild].errors == 1);
    const auto chain_directory = directory / "chain";
    fs::create_directories(chain_directory);
    save_plan(chain_directory / "execution.plan", plan, "adaptive");
    save_coalesced_result_plan(chain_directory, plan, map_view, *chain);
    receipts.clear();
    for (const auto &manifest : map_outputs) {
        AttemptCheckpoint receipt; receipt.identity = manifest.identity; receipt.selected = manifest; receipts.push_back(std::move(receipt));
    }
    check(encode_plan(*load_coalesced_result_plan(chain_directory, plan, "adaptive", receipts), "adaptive") == encode_plan(chain->plan, "adaptive"));
    const auto final = std::find_if(chain->plan.stages.begin(),chain->plan.stages.end(),[&](const auto &s) {return s.id == chain->plan.result_stage;});
    const auto next_parent_id = final->tasks[0].inputs[0].producer->stage_id;
    const auto next_parent = std::find_if(chain->plan.stages.begin(),chain->plan.stages.end(),[&](const auto &s) {return s.id == next_parent_id;});
    std::vector<ResultManifest> next_outputs;
    for (const auto &task : next_parent->tasks) {
        ResultManifest manifest{{"adaptive",next_parent_id,task.id,0},next_parent->operation,{}};
        for (const auto &port : task.output_ports) manifest.outputs.push_back({port.partition,"/tmp/next-"+std::to_string(task.id),5,10,port.port});
        next_outputs.push_back(manifest); AttemptCheckpoint proof; proof.identity = manifest.identity; proof.selected = manifest; receipts.push_back(std::move(proof));
    }
    MaterializationState next_state(chain->plan,"adaptive",fingerprint_local_file(chain_directory/"execution.plan").sha256);
    const auto next_view = next_state.commit(next_parent_id,next_outputs);
    const auto next = coalesce_result_partitions(chain->plan,next_view,100);
    check(next && next->task_groups.size() == 1);
    check(save_adaptive_result_plan(chain_directory,chain->plan,next_view,*next,receipts));
    check(fs::is_regular_file(chain_directory/"adaptive-revisions/1.plan"));
    const auto combined = load_coalesced_result_plan(chain_directory,plan,"adaptive",receipts);
    check(combined && encode_plan(*combined,"adaptive") == encode_plan(next->plan,"adaptive"));
    const auto incremental_directory = directory/"incremental";
    fs::create_directories(incremental_directory);
    save_plan(incremental_directory/"execution.plan",plan,"adaptive");
    const auto original_bytes = fingerprint_local_file(incremental_directory/"execution.plan").sha256;
    AdaptivePlanWriter writer(incremental_directory,plan,"adaptive");
    AdaptivePlanState live_state(plan,"adaptive");
    check(live_state.append(plan,map_view,*chain));
    rejects([&]{live_state.append(plan,map_view,*chain);});
    const auto independent = decode_plan(encode_plan(plan,"adaptive"),"adaptive");
    check(same_adaptive_plan(plan,independent));
    const auto changed_current = [&](auto mutate) {
        auto changed = independent;
        mutate(changed);
        check(!same_adaptive_plan(plan,changed));
        rejects([&] {writer.append(changed,map_view,*chain);});
        check(!fs::exists(incremental_directory/"result-coalescing.plan"));
    };
    changed_current([](auto &p) {p.strategy_reason += "changed";});
    changed_current([](auto &p) {++p.partition_count;});
    changed_current([](auto &p) {++p.result_port;});
    changed_current([](auto &p) {p.result_sql += " ";});
    changed_current([](auto &p) {p.snapshots.push_back({"other",1,"file:/snapshot",1});});
    changed_current([](auto &p) {++p.stages.front().tasks.front().output_ports.front().buckets;});
    changed_current([](auto &p) {p.stages.front().tasks.front().input_ports.front().read_group=7;});
    changed_current([](auto &p) {p.stages.front().tasks.front().inputs.front().range=ParquetReadRange{0,1};});
    changed_current([](auto &p) {
        auto &path=p.stages.front().tasks.front().inputs.front().file;
        path="/"+path.native(); // Preserve exact wire spelling, even for equivalent POSIX paths.
    });
    changed_current([](auto &p) {p.stages.front().tasks.front().local_plan=p.stages.front().local_plan;});
    changed_current([](auto &p) {p.stages.front().local_plan->outputs.front().required=false;});
    changed_current([](auto &p) {p.stages.front().local_plan->nodes.back().offset++;});
    changed_current([](auto &p) {p.stages.front().local_plan->nodes.back().rows_frame=LocalRowsFrame{};});
    // A retained non-const alias must not mutate the writer's committed state.
    auto aliased = independent;
    std::shared_ptr<BoundExpression> mutable_expression;
    for (auto &stage : aliased.stages) for (auto &node : stage.local_plan->nodes)
        if (!mutable_expression && !node.expressions.empty()) {
            mutable_expression=std::make_shared<BoundExpression>(*node.expressions.front());
            node.expressions.front()=mutable_expression;
        }
    check(bool(mutable_expression));
    const auto original_qualifier=mutable_expression->qualifier;
    mutable_expression->qualifier="frontend-only";
    check(!same_adaptive_plan(aliased,independent));
    rejects([&] {encode_plan(aliased,"adaptive");});
    rejects([&] {writer.append(aliased,map_view,*chain);});
    mutable_expression->qualifier=original_qualifier;
    const auto alias_directory=directory/"mutable-alias";
    fs::create_directories(alias_directory);
    save_plan(alias_directory/"execution.plan",aliased,"adaptive");
    ExecutionPlan codec_snapshot;
    const auto alias_wire=encode_plan(aliased,"adaptive",&codec_snapshot);
    check(alias_wire==encode_plan(aliased,"adaptive"));
    check(same_adaptive_plan(codec_snapshot,decode_plan(alias_wire,"adaptive")));
    check(same_adaptive_plan(codec_snapshot,aliased));
    AdaptivePlanWriter alias_writer(alias_directory,aliased,"adaptive");
    MaterializationState alias_state(aliased,"adaptive",original_bytes);
    ++mutable_expression->integer;
    check(!same_adaptive_plan(codec_snapshot,aliased));
    alias_state.replace_unstarted_tasks(chain->plan,chain->revised_stages);
    rejects([&] {alias_writer.append(aliased,map_view,*chain);});
    check(!fs::exists(alias_directory/"result-coalescing.plan"));
    AqeTelemetry record_observed(true);
    record_observed.context(chain->consumer_stage,1);
    auto wrong = *chain; wrong.producer_generation++;
    AdaptiveDiagnostics journal_diagnostics;journal_diagnostics.context(chain->consumer_stage,1);
    rejects([&] {writer.append(plan,map_view,wrong,nullptr,&record_observed,&journal_diagnostics);});
    check(journal_diagnostics.count(AdaptivePhase::CandidateValidation,AdaptiveOutcome::Failed)==1);
    check(journal_diagnostics.count(AdaptivePhase::Publication,AdaptiveOutcome::Completed)==0);
    check(record_observed.metrics()[AqeTelemetry::RecordAppend].errors == 1);
    check(record_observed.metrics()[AqeTelemetry::RecordCandidate].errors == 1);
    check(record_observed.metrics()[AqeTelemetry::RecordPlanEncode].calls == 0);
    check(!fs::exists(incremental_directory/"result-coalescing.plan"));
    auto unrelated = *chain; unrelated.plan.strategy_reason += "changed";
    rejects([&] {writer.append(plan,map_view,unrelated);});
    check(!fs::exists(incremental_directory/"result-coalescing.plan"));
    check(writer.append(plan,map_view,*chain,nullptr,&record_observed,&journal_diagnostics));
    check(journal_diagnostics.count(AdaptivePhase::CandidateValidation,AdaptiveOutcome::Completed)==1);
    check(journal_diagnostics.count(AdaptivePhase::Publication,AdaptiveOutcome::Completed)==1);
    check(journal_diagnostics.count(AdaptivePhase::WriterInstall,AdaptiveOutcome::Completed)==1);
    check(journal_diagnostics.count(AdaptivePhase::Activation,AdaptiveOutcome::Completed)==0); // Persistence is not activation.
    rejects([&] {writer.append(plan,map_view,*chain);});
    const auto validated = writer.validated_plan();
    MaterializationState fast(plan,"adaptive",original_bytes);
    AqeTelemetry fast_timing(true);
    fast.replace_unstarted_tasks(chain->plan,chain->revised_stages,&fast_timing,&validated);
    check(fast_timing.metrics()[AqeTelemetry::ContractEncodeCompare].calls == 1);
    // Both installation paths must detach caller-retained mutable expressions.
    for (bool use_evidence : {false,true}) {
        auto incoming=decode_plan(encode_plan(chain->plan,"adaptive"),"adaptive");
        std::shared_ptr<BoundExpression> retained;
        for (auto &stage : incoming.stages) if (stage.local_plan) for (auto &node : stage.local_plan->nodes)
            if (!retained && !node.expressions.empty()) {
                retained=std::make_shared<BoundExpression>(*node.expressions.front());
                node.expressions.front()=retained;
            }
        check(bool(retained));
        MaterializationState installed(plan,"adaptive",original_bytes);
        installed.replace_unstarted_tasks(incoming,chain->revised_stages,nullptr,use_evidence?&validated:nullptr);
        retained->qualifier="caller-mutated";
        // Unchanged committed revision remains admissible; a borrowed caller
        // expression must not change the private contract comparison baseline.
        installed.replace_unstarted_tasks(chain->plan,{},nullptr,&validated);
    }
    const auto reject_activation = [&](auto mutate) {
        auto changed = decode_plan(encode_plan(chain->plan,"adaptive"),"adaptive");
        mutate(changed);
        MaterializationState checked_state(plan,"adaptive",original_bytes);
        AdaptiveDiagnostics rejected_install;
        rejects([&] {AdaptiveDiagnostics::Scope scope(&rejected_install,AdaptivePhase::OutputInstall);checked_state.replace_unstarted_tasks(changed,chain->revised_stages,nullptr,&validated);scope.complete();});
        check(rejected_install.count(AdaptivePhase::OutputInstall,AdaptiveOutcome::Failed)==1 && !rejected_install.count(AdaptivePhase::OutputInstall,AdaptiveOutcome::Completed));
        rejects([&] {checked_state.replace_unstarted_tasks(changed,chain->revised_stages);});
        // Rejection must not install a partial new plan.
        checked_state.replace_unstarted_tasks(chain->plan,chain->revised_stages,nullptr,&validated);
    };
    reject_activation([](auto &p) {p.strategy_reason += "changed";});
    reject_activation([](auto &p) {p.result_sql += " ";});
    reject_activation([](auto &p) {p.snapshots.push_back({"other",1,"file:/other",1});});
    reject_activation([](auto &p) {p.stages.front().tasks.front().inputs.front().file="/other";});
    reject_activation([](auto &p) {p.stages.front().local_plan->nodes.back().offset++;});
    MaterializationState undeclared(plan,"adaptive",original_bytes);
    rejects([&] {undeclared.replace_unstarted_tasks(chain->plan,{},nullptr,&validated);});
    MaterializationState foreign(plan,"different-query",original_bytes);
    rejects([&] {foreign.replace_unstarted_tasks(chain->plan,chain->revised_stages,nullptr,&validated);});
    auto malformed=chain->plan;malformed.strategy_reason.push_back('\0');
    validate_plan(malformed); // Graph-valid, but forbidden by the wire gate.
    rejects([&] {undeclared.replace_unstarted_tasks(malformed,chain->revised_stages);});
    auto rejected_output=independent;
    rejects([&] {encode_plan(malformed,"adaptive",&rejected_output);});
    check(same_adaptive_plan(rejected_output,independent));
    rejects([&] {encode_plan(chain->plan,"",&rejected_output);});
    check(same_adaptive_plan(rejected_output,independent));
    auto oversized=chain->plan;oversized.strategy_reason=std::string(8*1024*1024,'x');
    rejects([&] {undeclared.replace_unstarted_tasks(oversized,chain->revised_stages);});
    rejects([&] {encode_plan(oversized,"adaptive",&rejected_output);});
    check(same_adaptive_plan(rejected_output,independent));
    record_observed.context(next->consumer_stage,2);
    check(writer.append(chain->plan,next_view,*next,nullptr,&record_observed));
    check(record_observed.metrics()[AqeTelemetry::RecordPlanEncode].calls == 2);
    check(record_observed.metrics()[AqeTelemetry::RecordSnapshotDecode].calls == 0);
    check(record_observed.metrics()[AqeTelemetry::RecordPreviousDigest].calls == 1);
    check(record_observed.metrics()[AqeTelemetry::RecordPublish].calls == 2);
    check(record_observed.metrics()[AqeTelemetry::RecordInstall].calls == 2);
    // The reused canonical encoding must preserve the existing persisted chain
    // byte for byte, including both the initial record and later revisions.
    for (const auto &record : {"result-coalescing.plan", "adaptive-revisions/1.plan"})
        check(fingerprint_local_file(incremental_directory/record).sha256 ==
            fingerprint_local_file(chain_directory/record).sha256);
    const auto incremental = load_coalesced_result_plan(incremental_directory,plan,"adaptive",receipts);
    check(incremental && encode_plan(*incremental,"adaptive") == encode_plan(next->plan,"adaptive"));
    check(fingerprint_local_file(incremental_directory/"execution.plan").sha256 == original_bytes);
    rejects([&] {AdaptivePlanWriter reopened(incremental_directory,plan,"adaptive");});
    auto incomplete = receipts; incomplete.pop_back();
    rejects([&] {load_coalesced_result_plan(incremental_directory,plan,"adaptive",incomplete);});
    auto missing_next = receipts; missing_next.pop_back();
    rejects([&] {load_coalesced_result_plan(chain_directory,plan,"adaptive",missing_next);});
    rejects([&] {save_adaptive_result_plan(chain_directory,chain->plan,next_view,*next,receipts);});
    fs::rename(chain_directory/"adaptive-revisions/1.plan",chain_directory/"adaptive-revisions/2.plan");
    rejects([&] {load_coalesced_result_plan(chain_directory,plan,"adaptive",receipts);});
    fs::rename(chain_directory/"adaptive-revisions/2.plan",chain_directory/"adaptive-revisions/1.plan");
    {std::ofstream pending(chain_directory/"adaptive-revisions/2.plan.tmp");pending << "unpublished";}
    check(load_coalesced_result_plan(chain_directory,plan,"adaptive",receipts).has_value());
    fs::remove(chain_directory/"adaptive-revisions/2.plan.tmp");
    const auto revision = chain_directory/"adaptive-revisions/1.plan";
    fs::permissions(revision,fs::perms::owner_write,fs::perm_options::add);
    std::ifstream revision_input(revision,std::ios::binary);
    const std::string revision_text{std::istreambuf_iterator<char>(revision_input),std::istreambuf_iterator<char>()}; revision_input.close();
    auto wrong_previous = revision_text;
    const auto previous_digest = fingerprint_local_file(chain_directory/"result-coalescing.plan").sha256;
    const auto digest_at = wrong_previous.find(previous_digest); check(digest_at != std::string::npos);
    wrong_previous[digest_at] = wrong_previous[digest_at] == 'a' ? 'b' : 'a';
    {std::ofstream corrupt(revision,std::ios::binary);corrupt << wrong_previous;}
    rejects([&] {load_coalesced_result_plan(chain_directory,plan,"adaptive",receipts);});
    {std::ofstream restore(revision,std::ios::binary);restore << revision_text;}
    fs::rename(chain_directory/"result-coalescing.plan",chain_directory/"initial-removed");
    rejects([&] {load_coalesced_result_plan(chain_directory,plan,"adaptive",receipts);});
    fs::rename(chain_directory/"initial-removed",chain_directory/"result-coalescing.plan");
    {std::ofstream corrupt(revision,std::ios::app);corrupt << "trailing";}
    rejects([&] {load_coalesced_result_plan(chain_directory,plan,"adaptive",receipts);});
    StageExecutionState lifecycle(plan, "adaptive");
    for (auto id : validate_plan(plan)) {
        if (id == consumer->id) break;
        lifecycle.complete(lifecycle.begin(id, {}));
    }
    lifecycle.validate_unstarted_tasks(chain->plan, chain->revised_stages);
    lifecycle.validate_unstarted_tasks(chain->plan, chain->revised_stages); // No state transition.
    auto duplicate_stages=chain->revised_stages;duplicate_stages.push_back(duplicate_stages.front());
    rejects([&] {lifecycle.validate_unstarted_tasks(chain->plan,duplicate_stages);});
    auto cancelled=lifecycle;cancelled.abort(true);
    rejects([&] {cancelled.validate_unstarted_tasks(chain->plan,chain->revised_stages);});
    lifecycle.replace_unstarted_tasks(chain->plan, chain->revised_stages);
    lifecycle.begin(consumer->id, {});
    StageOutputTracker guarded_outputs(plan,"adaptive",std::string(64,'a'),chain_directory);
    const auto original_missing=guarded_outputs.missing(consumer->id);
    rejects([&] {
        lifecycle.validate_unstarted_tasks(chain->plan,chain->revised_stages);
        guarded_outputs.replace_unstarted_tasks(chain->plan,chain->revised_stages);
    });
    check(guarded_outputs.missing(consumer->id)==original_missing);
    rejects([&] { lifecycle.replace_unstarted_tasks(chain->plan, chain->revised_stages); });
}
void native_range_contracts() {
    const Schema data{{1,"k",{},true}},bounds{{1,"lo",{},true},{2,"hi",{},true}},routed{{1,"k",{},true},{2,"bucket",{},false}};
    const auto fragment=[](Schema output,std::vector<NativeTaskSource> sources){NativeTaskFragment f;f.format_version=2;f.engine_version="v2.0.0";f.build_id=native_fragment_build_id;f.payload="range-master-contract";f.sources=std::move(sources);f.output_schema=std::move(output);f.partitioning={NativePartitionScope::RowLocal,{}};return f;};
    ExecutionPlan plan;plan.partition_count=2;plan.partition_rule=PartitionRule::DuckDBHash;plan.result_stage=4;plan.result_sql="SELECT * FROM input";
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
    ExecutionPlan plan;plan.partition_count=4;plan.partition_rule=PartitionRule::DuckDBHash;plan.result_stage=3;plan.result_sql="SELECT * FROM input";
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
    std::vector<Materialization> views;std::vector<AttemptCheckpoint> receipts;
    for(uint32_t side=1;side<=2;++side) {
        std::vector<ResultManifest> manifests;
        for(const auto &task:plan.stages[side-1].tasks) {
            ResultManifest manifest{{"native-aqe",side,task.id,0},TaskOperation::LocalPlan,{}};
            for(uint32_t bucket=0;bucket<4;++bucket)manifest.outputs.push_back({bucket,"/tmp/native-aqe-block-"+std::to_string(side)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),5,10,0});
            manifests.push_back(manifest);AttemptCheckpoint receipt;receipt.identity=manifest.identity;receipt.selected=manifest;receipts.push_back(receipt);
        }MaterializationState state(plan,"native-aqe",digest);views.push_back(state.commit(side,manifests));
    }
    check(!coalesce_join_partitions(plan,3,views[0],views[1]));
    check(!coalesce_stage_partitions(plan,3,views[0]));
    const auto coalesced=coalesce_join_partitions(plan,3,views[0],views[1],1000,inspector);
    check(coalesced && coalesced->plan.stages.back().tasks.size()==1);
    check(encode_native_task_fragment(*coalesced->plan.stages.back().native_fragment)==encode_native_task_fragment(fragment));
    const auto broadcast=broadcast_join_partitions(plan,3,views[0],views[1],1000,inspector);check(broadcast && broadcast->broadcast_right);
    check(broadcast->plan.stages[0].exchanges[0].kind==ExchangeKind::Hash && broadcast->plan.stages[1].exchanges[0].kind==ExchangeKind::Hash);
    AdaptiveOptimizationOptions options;check(select_adaptive_plan(plan,3,views[0],&views[1],options,nullptr,inspector).has_value()); // Default policy can inspect native skew and keep its existing thresholds.
    auto bad_inspector=[&](const NativeTaskFragment &input){auto proof=inspector(input);proof->broadcast_fragment.payload="changed";return proof;};
    rejects([&]{coalesce_join_partitions(plan,3,views[0],views[1],1000,bad_inspector);});
    AdaptivePlanState live(plan,"native-aqe",inspector);check(live.append(plan,views[0],*broadcast,&views[1]));
    AdaptivePlanWriter writer(dir,plan,"native-aqe",inspector);check(writer.append(plan,views[0],*broadcast,&views[1]));
    const auto restored=load_coalesced_result_plan(dir,plan,"native-aqe",receipts,inspector);
    check(restored && encode_plan(*restored,"native-aqe")==encode_plan(broadcast->plan,"native-aqe"));
    rejects([&]{load_coalesced_result_plan(dir,plan,"native-aqe",receipts);});
    auto stale=views[0];stale.generation=0;rejects([&]{coalesce_join_partitions(plan,3,stale,views[1],1000,inspector);});
    std::vector<Materialization> skew_views;std::vector<AttemptCheckpoint> skew_receipts;
    for(uint32_t side=1;side<=2;++side) {
        std::vector<ResultManifest> manifests;
        for(const auto &task:plan.stages[side-1].tasks) {
            ResultManifest manifest{{"native-aqe",side,task.id,0},TaskOperation::LocalPlan,{}};
            for(uint32_t bucket=0;bucket<4;++bucket)manifest.outputs.push_back({bucket,"/tmp/native-skew-"+std::to_string(side)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),5,bucket?10ULL:1000ULL,0});
            manifests.push_back(manifest);AttemptCheckpoint receipt;receipt.identity=manifest.identity;receipt.selected=manifest;skew_receipts.push_back(receipt);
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
    AdaptivePlanWriter skew_writer(skew_dir,plan,"native-aqe",inspector);check(skew_writer.append(plan,skew_views[0],*skew,&skew_views[1]));
    const auto skew_restored=load_coalesced_result_plan(skew_dir,plan,"native-aqe",skew_receipts,inspector);
    check(skew_restored && encode_plan(*skew_restored,"native-aqe")==encode_plan(skew->plan,"native-aqe"));
    rejects([&]{load_coalesced_result_plan(skew_dir,plan,"native-aqe",skew_receipts);});

}
void adaptive_join_coalescing() {
    const auto plan = inner_join_plan({"/tmp/join-left-a.parquet", "/tmp/join-left-b.parquet"},
        {"/tmp/join-right-a.parquet", "/tmp/join-right-b.parquet"}, 4);
    const auto join = std::find_if(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
        return stage.local_plan && std::any_of(stage.local_plan->nodes.begin(), stage.local_plan->nodes.end(),
            [](const auto &node) { return node.kind == LocalNodeKind::InnerJoin; });
    });
    check(join != plan.stages.end() && join->tasks[0].input_ports.size() == 2);
    namespace fs = std::filesystem;
    const auto directory = fs::temp_directory_path() / ("cspark-join-coalescing-" + std::to_string(getpid()));
    fs::create_directories(directory);
    struct Cleanup { fs::path path; ~Cleanup() { std::error_code error; fs::remove_all(path, error); } } cleanup{directory};
    save_plan(directory / "execution.plan", plan, "join-adaptive");
    const auto digest = fingerprint_local_file(directory / "execution.plan").sha256;
    std::vector<Materialization> views;
    std::vector<AttemptCheckpoint> receipts;
    size_t producers = 0;
    for (const auto &port : join->tasks[0].input_ports) {
        const auto id = join->tasks[0].inputs[port.inputs[0]].producer->stage_id;
        const auto parent = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        producers += parent->tasks.size();
        std::vector<ResultManifest> manifests;
        for (const auto &task : parent->tasks) {
            ResultManifest manifest{{"join-adaptive", id, task.id, 0}, parent->operation, {}};
            for (const auto &output : task.output_ports) for (uint32_t bucket = 0; bucket < output.buckets; ++bucket)
                manifest.outputs.push_back({bucket, "/tmp/join-map-"+std::to_string(id)+"-"+std::to_string(task.id)+"-"+std::to_string(output.port)+"-"+std::to_string(bucket),
                    5, 10, output.port});
            manifests.push_back(std::move(manifest));
        }
        MaterializationState state(plan, "join-adaptive", digest);
        views.push_back(state.commit(id, manifests));
        for (const auto &manifest : manifests) {
            AttemptCheckpoint receipt; receipt.identity = manifest.identity; receipt.selected = manifest; receipts.push_back(std::move(receipt));
        }
    }
    const auto decision = coalesce_join_partitions(plan, join->id, views[0], views[1], producers*20+1);
    const auto broadcast = broadcast_join_partitions(plan, join->id, views[0], views[1]);
    check(broadcast && broadcast->broadcast_right && broadcast->task_groups.size() == join->tasks.size() &&
        broadcast->revised_stages == std::vector<uint32_t>{join->id});
    check(!broadcast_join_partitions(plan, join->id, views[0], views[1], 1));
    // Reusing the Join proof within one decision must preserve the standalone
    // rule order for every policy combination, including rejected candidates.
    for (unsigned mask = 0; mask < 8; ++mask) {
        AdaptiveOptimizationOptions options;
        options.skew = mask & 1; options.broadcast = mask & 2; options.coalesce = mask & 4;
        std::optional<CoalescedResultPlan> expected;
        if (options.skew) expected = split_skew_join_with_consumers(plan, join->id, views[0], views[1]);
        if (!expected && options.broadcast) expected = broadcast_join_partitions(plan, join->id, views[0], views[1]);
        if (!expected && options.coalesce) expected = coalesce_join_partitions(plan, join->id, views[0], views[1]);
        const auto actual = select_adaptive_plan(plan, join->id, views[0], &views[1], options);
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
    rejects([&] { select_adaptive_plan(plan, join->id, views[0], &changed_view); });
    auto changed_plan = plan; changed_plan.stages.push_back(plan.stages.front());
    rejects([&] { select_adaptive_plan(changed_plan, join->id, views[0], &views[1]); });
    AdaptiveOptimizationOptions policy;
    policy.skew=false;policy.coalesce=false;
    AdaptiveDecisionDiagnostic diagnostic;
    const auto observed=select_adaptive_plan(plan,join->id,views[0],&views[1],policy,&diagnostic);
    check(observed->broadcast_right && diagnostic.stage==join->id && diagnostic.paired);
    check(diagnostic.candidates[0]==AdaptiveCandidateResult::Disabled && diagnostic.candidates[1]==AdaptiveCandidateResult::Selected && diagnostic.candidates[2]==AdaptiveCandidateResult::Disabled);
    check(encode_plan(observed->plan,"adaptive")==encode_plan(select_adaptive_plan(plan,join->id,views[0],&views[1],policy)->plan,"adaptive"));
    policy.coalesce=true;select_adaptive_plan(plan,join->id,views[0],&views[1],policy,&diagnostic);
    check(diagnostic.candidates[2]==AdaptiveCandidateResult::NotReached);policy.coalesce=false;
    set_adaptive_rule(policy,"broadcast",false);
    check(!select_adaptive_plan(plan,join->id,views[0],&views[1],policy,&diagnostic));
    check(std::all_of(diagnostic.candidates.begin(),diagnostic.candidates.end(),[](auto r){return r==AdaptiveCandidateResult::Disabled;}));
    set_adaptive_rule(policy,"coalesce",true);
    const auto only_coalesce=select_adaptive_plan(plan,join->id,views[0],&views[1],policy,&diagnostic);
    check(diagnostic.candidates[2]==AdaptiveCandidateResult::Selected);
    check(only_coalesce && !only_coalesce->broadcast_right && only_coalesce->plan.stages.back().tasks.size()<join->tasks.size());
    rejects([&]{set_adaptive_rule(policy,"unknown",true);});
    {
        const auto sparse_plan=inner_join_plan({"/tmp/sparse-left"},{"/tmp/sparse-right"},8);
        const auto consumer=std::find_if(sparse_plan.stages.begin(),sparse_plan.stages.end(),[](const auto &s){
            return s.local_plan && std::any_of(s.local_plan->nodes.begin(),s.local_plan->nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::InnerJoin;});});
        check(consumer!=sparse_plan.stages.end());
        std::vector<Materialization> materialized;
        for(unsigned side=0;side<2;++side) {
            const auto &read=consumer->tasks.front().input_ports[side];
            const auto parent_id=consumer->tasks.front().inputs[read.inputs.front()].producer->stage_id;
            const auto &parent=*std::find_if(sparse_plan.stages.begin(),sparse_plan.stages.end(),[&](const auto &s){return s.id==parent_id;});
            std::vector<ResultManifest> manifests;
            for(const auto &task:parent.tasks) {
                ResultManifest manifest{{"sparse",parent_id,task.id,0},parent.operation,{}};
                for(const auto &port:task.output_ports)for(uint32_t bucket=0;bucket<port.buckets;++bucket)
                    manifest.outputs.push_back({bucket,"/tmp/sparse-"+std::to_string(parent_id)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),
                        uint64_t(side==0 || bucket==0?5:0),10,port.port});
                manifests.push_back(std::move(manifest));
            }
            MaterializationState state(sparse_plan,"sparse",digest);
            materialized.push_back(state.commit(parent_id,manifests));
        }
        AdaptiveOptimizationOptions sparse_policy;sparse_policy.skew=false;sparse_policy.coalesce=false;
        check(select_adaptive_plan(sparse_plan,consumer->id,materialized[0],&materialized[1],sparse_policy)->broadcast_right);
        set_adaptive_rule(sparse_policy,"avoid-sparse-broadcast",true);
        check(!select_adaptive_plan(sparse_plan,consumer->id,materialized[0],&materialized[1],sparse_policy,&diagnostic));
        check(diagnostic.candidates[1]==AdaptiveCandidateResult::SparseRejected);
        set_adaptive_rule(sparse_policy,"coalesce",true);
        const auto fallback=select_adaptive_plan(sparse_plan,consumer->id,materialized[0],&materialized[1],sparse_policy);
        check(fallback && !fallback->broadcast_right);
    }

    const auto switched = std::find_if(broadcast->plan.stages.begin(), broadcast->plan.stages.end(), [&](const auto &s) { return s.id == join->id; });
    for (size_t i = 0; i < switched->tasks.size(); ++i) {
        const auto &task = switched->tasks[i];
        check(task.id == join->tasks[i].id && task.input_ports[0].kind == PartitionReadKind::Shuffle &&
            task.input_ports[1].kind == PartitionReadKind::Broadcast && task.input_ports[1].inputs.size() == views[1].blocks.size());
        for (auto index : task.input_ports[0].inputs)
            check(task.inputs[index].producer->partition == i);
    }
    const auto broadcast_directory = directory / "broadcast"; fs::create_directory(broadcast_directory);
    save_plan(broadcast_directory / "execution.plan", plan, "join-adaptive");
    save_coalesced_result_plan(broadcast_directory, plan, views[0], *broadcast, &views[1]);
    const auto broadcast_restored = load_coalesced_result_plan(broadcast_directory, plan, "join-adaptive", receipts);
    check(broadcast_restored && encode_plan(*broadcast_restored, "join-adaptive") == encode_plan(broadcast->plan, "join-adaptive"));
    auto missing_broadcast_receipt = receipts; missing_broadcast_receipt.pop_back();
    rejects([&] { load_coalesced_result_plan(broadcast_directory, plan, "join-adaptive", missing_broadcast_receipt); });
    auto partial_broadcast = broadcast->plan;
    auto &partial_join = *std::find_if(partial_broadcast.stages.begin(), partial_broadcast.stages.end(), [&](const auto &s) { return s.id == join->id; });
    partial_join.tasks[0].input_ports[1].inputs.pop_back();
    rejects([&] { validate_plan(partial_broadcast); });
    // Broadcasting preserves each task's Join rows; aggregation must remain
    // task-local with exactly the same acceptance and output boundaries.
    auto fused = plan;
    std::set<uint32_t> needed{join->id};
    for (size_t pass = 0; pass < plan.stages.size(); ++pass)
        for (const auto &stage : plan.stages) if (needed.count(stage.id))
            for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
                if (input.producer) needed.insert(input.producer->stage_id);
    fused.stages.erase(std::remove_if(fused.stages.begin(), fused.stages.end(), [&](const auto &s) { return !needed.count(s.id); }), fused.stages.end());
    auto &fused_join = *std::find_if(fused.stages.begin(), fused.stages.end(), [&](const auto &s) { return s.id == join->id; });
    LocalPlanNode aggregate; aggregate.kind = LocalNodeKind::Aggregate;
    for (const auto &node : fused_join.local_plan->nodes) aggregate.id = std::max(aggregate.id, node.id + 1);
    aggregate.children = {fused_join.local_plan->outputs[0].node};
    aggregate.schema = {{901, "count", {TypeKind::BigInt}, false}};
    aggregate.aggregates = {{LocalAggregateKind::CountStar, {}}};
    fused_join.local_plan->nodes.push_back(aggregate); fused_join.local_plan->outputs[0].node = aggregate.id;
    fused.result_stage = join->id; fused.result_port = fused_join.local_plan->outputs[0].id;
    const auto fused_directory = directory / "fused"; fs::create_directory(fused_directory);
    save_plan(fused_directory / "execution.plan", fused, "join-adaptive");
    auto fused_views = views;
    for (auto &view : fused_views) view.statistics.plan_sha256 = fingerprint_local_file(fused_directory / "execution.plan").sha256;
    const auto fused_broadcast = broadcast_join_partitions(fused, join->id, fused_views[0], fused_views[1]);
    check(fused_broadcast && !coalesce_join_partitions(fused, join->id, fused_views[0], fused_views[1]));
    const auto changed_join = std::find_if(fused_broadcast->plan.stages.begin(), fused_broadcast->plan.stages.end(), [&](const auto &s) { return s.id == join->id; });
    check(encode_local_plan(*changed_join->local_plan) == encode_local_plan(*fused_join.local_plan) && changed_join->tasks.size() == fused_join.tasks.size());
    save_coalesced_result_plan(fused_directory, fused, fused_views[0], *fused_broadcast, &fused_views[1]);
    const auto fused_restored = load_coalesced_result_plan(fused_directory, fused, "join-adaptive", receipts);
    check(fused_restored && encode_plan(*fused_restored, "join-adaptive") == encode_plan(fused_broadcast->plan, "join-adaptive"));
    auto skew_plan = plan;
    skew_plan.stages.erase(std::remove_if(skew_plan.stages.begin(), skew_plan.stages.end(), [&](const auto &s) { return !needed.count(s.id); }), skew_plan.stages.end());
    skew_plan.result_stage = join->id; skew_plan.result_port = join->local_plan->outputs[0].id;
    const auto skew_directory = directory / "skew"; fs::create_directory(skew_directory);
    save_plan(skew_directory / "execution.plan", skew_plan, "join-adaptive");
    const auto skew_digest = fingerprint_local_file(skew_directory / "execution.plan").sha256;
    auto skew_views = views; std::vector<AttemptCheckpoint> skew_receipts;
    for (size_t side = 0; side < skew_views.size(); ++side) {
        auto &view = skew_views[side];
        std::map<uint32_t, ResultManifest> selected;
        const auto parent = std::find_if(skew_plan.stages.begin(), skew_plan.stages.end(), [&](const auto &s) { return s.id == view.statistics.stage_id; });
        for (auto &block : view.blocks) {
            if (!side) block.output.bytes = block.output.partition == 0 ? 100 : 1;
            auto entry = selected.emplace(block.producer.task_id, ResultManifest{block.producer, parent->operation, {}});
            entry.first->second.outputs.push_back(block.output);
        }
        std::vector<ResultManifest> manifests;
        for (const auto &entry : selected) {
            manifests.push_back(entry.second);
            AttemptCheckpoint receipt; receipt.identity = entry.second.identity; receipt.selected = entry.second; skew_receipts.push_back(std::move(receipt));
        }
        view.statistics = summarize_stage(skew_plan, "join-adaptive", skew_digest, parent->id, manifests);
    }
    const auto skew = split_skew_join_partitions(skew_plan, join->id, skew_views[0], skew_views[1], 64);
    check(skew && skew->skew_left && !skew->broadcast_right && skew->task_groups.size() == join->tasks.size()+1);
    const auto skew_stage = std::find_if(skew->plan.stages.begin(), skew->plan.stages.end(), [&](const auto &s) { return s.id == join->id; });
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> probe_blocks;
    size_t hot_tasks = 0;
    for (const auto &task : skew_stage->tasks) {
        check(task.input_ports[0].kind == PartitionReadKind::SkewProbe && task.input_ports[1].kind == PartitionReadKind::SkewBuild);
        if (task.inputs[0].producer->partition == 0) ++hot_tasks;
        for (auto index : task.input_ports[0].inputs) {
            const auto &ref = *task.inputs[index].producer;
            check(probe_blocks.emplace(ref.task_id, ref.port, ref.partition).second);
        }
        check(task.input_ports[1].inputs.size() == 2);
    }
    check(hot_tasks == 2 && probe_blocks.size() == skew_views[0].blocks.size());
    const auto skew_wire = encode_plan(skew->plan, "join-adaptive");
    check(skew_wire.rfind("CSPARK_EXECUTION_PLAN 6\n",0) == 0 && encode_plan(decode_plan(skew_wire,"join-adaptive"),"join-adaptive") == skew_wire);
    save_coalesced_result_plan(skew_directory, skew_plan, skew_views[0], *skew, &skew_views[1]);
    const auto skew_restored = load_coalesced_result_plan(skew_directory, skew_plan, "join-adaptive", skew_receipts);
    check(skew_restored && encode_plan(*skew_restored,"join-adaptive") == skew_wire);
    auto bad_skew = skew->plan;
    auto &bad_stage = *std::find_if(bad_skew.stages.begin(), bad_skew.stages.end(), [&](const auto &s) { return s.id == join->id; });
    bad_stage.tasks[1].inputs[0] = bad_stage.tasks[0].inputs[0];
    rejects([&] { validate_plan(bad_skew); });
    bad_skew = skew->plan;
    auto &partial_stage = *std::find_if(bad_skew.stages.begin(), bad_skew.stages.end(), [&](const auto &s) { return s.id == join->id; });
    partial_stage.tasks[0].inputs.pop_back(); partial_stage.tasks[0].input_ports[1].inputs.pop_back();
    rejects([&] { validate_plan(bad_skew); });
    auto missing_skew_receipt = skew_receipts; missing_skew_receipt.pop_back();
    rejects([&] { load_coalesced_result_plan(skew_directory, skew_plan, "join-adaptive", missing_skew_receipt); });
    check(!split_skew_join_partitions(skew_plan,join->id,skew_views[0],skew_views[1],1000));
    for (const bool right_only : {false, true}) {
        const auto paired_directory = directory / (right_only ? "right-skew" : "paired-skew"); fs::create_directory(paired_directory);
        save_plan(paired_directory / "execution.plan", skew_plan, "join-adaptive");
        auto paired_views = skew_views; std::vector<AttemptCheckpoint> paired_receipts;
        for (size_t side = 0; side < paired_views.size(); ++side) {
            auto &view = paired_views[side]; std::map<uint32_t, ResultManifest> selected;
            const auto parent = std::find_if(skew_plan.stages.begin(), skew_plan.stages.end(), [&](const auto &s) { return s.id == view.statistics.stage_id; });
            for (auto &block : view.blocks) {
                block.output.bytes = block.output.partition == 0 && (side || !right_only) ? 100 : 1;
                auto entry = selected.emplace(block.producer.task_id, ResultManifest{block.producer, parent->operation, {}});
                entry.first->second.outputs.push_back(block.output);
            }
            std::vector<ResultManifest> manifests;
            for (const auto &entry : selected) {
                manifests.push_back(entry.second);
                AttemptCheckpoint receipt; receipt.identity = entry.second.identity; receipt.selected = entry.second; paired_receipts.push_back(std::move(receipt));
            }
            view.statistics = summarize_stage(skew_plan,"join-adaptive",skew_digest,parent->id,manifests);
        }
        const auto paired = split_paired_skew_join_partitions(skew_plan,join->id,paired_views[0],paired_views[1],64);
        check(paired && paired->skew_pair && !paired->skew_left && paired->task_groups.size() == join->tasks.size()+(right_only?1:3));
        const auto stage = std::find_if(paired->plan.stages.begin(), paired->plan.stages.end(), [&](const auto &s) { return s.id == join->id; });
        std::set<std::tuple<uint32_t,uint32_t,uint32_t>> pairs;
        for (const auto &task : stage->tasks) {
            check(task.input_ports[0].kind == PartitionReadKind::SkewPairLeft && task.input_ports[1].kind == PartitionReadKind::SkewPairRight);
            for (auto li : task.input_ports[0].inputs) for (auto ri : task.input_ports[1].inputs) {
                const auto &l = *task.inputs[li].producer, &r = *task.inputs[ri].producer;
                check(l.partition == r.partition && pairs.emplace(l.partition,l.task_id,r.task_id).second);
            }
        }
        check(pairs.size() == 16); // Two left producers x two right producers x four buckets, exactly once.
        const auto wire = encode_plan(paired->plan,"join-adaptive");
        check(wire.rfind("CSPARK_EXECUTION_PLAN 7\n",0) == 0 && encode_plan(decode_plan(wire,"join-adaptive"),"join-adaptive") == wire);
        save_coalesced_result_plan(paired_directory,skew_plan,paired_views[0],*paired,&paired_views[1]);
        const auto restored = load_coalesced_result_plan(paired_directory,skew_plan,"join-adaptive",paired_receipts);
        check(restored && encode_plan(*restored,"join-adaptive") == wire);
        auto duplicate = paired->plan;
        auto &tasks = std::find_if(duplicate.stages.begin(),duplicate.stages.end(),[&](const auto &s) {return s.id == join->id;})->tasks;
        tasks[1].inputs = tasks[0].inputs; tasks[1].input_ports = tasks[0].input_ports;
        rejects([&] {validate_plan(duplicate);});
        auto incomplete = paired->plan;
        auto &incomplete_tasks = std::find_if(incomplete.stages.begin(),incomplete.stages.end(),[&](const auto &s) {return s.id == join->id;})->tasks;
        incomplete_tasks.erase(incomplete_tasks.begin()+1);
        rejects([&] {validate_plan(incomplete);});
        if (!right_only) {
            auto overlap = paired->plan;
            auto &overlap_tasks = std::find_if(overlap.stages.begin(),overlap.stages.end(),[&](const auto &s) {return s.id == join->id;})->tasks;
            overlap_tasks[2].inputs.push_back(overlap_tasks[0].inputs[0]);
            overlap_tasks[2].input_ports[0].inputs.push_back(static_cast<uint32_t>(overlap_tasks[2].inputs.size()-1));
            rejects([&] {validate_plan(overlap);});
            for (const auto kind : {PartitionReadKind::Narrow, PartitionReadKind::Gather, PartitionReadKind::Shuffle}) {
                auto continuation = skew_plan;
                auto &producer = *std::find_if(continuation.stages.begin(),continuation.stages.end(),[&](const auto &s) {return s.id == join->id;});
                const auto payload = stage_output_schema(producer,continuation.result_port);
                uint32_t exchange_id = 1, consumer_id = 1;
                for (const auto &s : continuation.stages) {
                    consumer_id = std::max(consumer_id,s.id+1);
                    for (const auto &e : s.exchanges) exchange_id = std::max(exchange_id,e.id+1);
                }
                if (kind != PartitionReadKind::Narrow) {
                    producer.exchanges.push_back({exchange_id,continuation.result_port,
                        kind == PartitionReadKind::Gather ? ExchangeKind::Gather : ExchangeKind::Hash,
                        kind == PartitionReadKind::Gather ? 1u : 2u,kind == PartitionReadKind::Gather ? 0u : payload[0].id});
                    if (kind == PartitionReadKind::Shuffle) for (auto &task : producer.tasks) {
                        task.output_ports[0].layout = OutputLayout::Hash; task.output_ports[0].buckets = 2; task.output_ports[0].key_field = payload[0].id;
                    }
                }
                PlanStage consumer; consumer.id = consumer_id; consumer.operation = TaskOperation::LocalPlan;
                LocalPlanNode input; input.id = 0; input.kind = LocalNodeKind::Input; input.schema = payload;
                auto count = aggregate; count.id = 1; count.children = {0};
                consumer.local_plan = LocalPlan{1,{{0,payload}},{input,count},{{0,1,true}}};
                const auto task_count = kind == PartitionReadKind::Narrow ? producer.tasks.size() : (kind == PartitionReadKind::Gather ? 1u : 2u);
                for (size_t i = 0; i < task_count; ++i) {
                    PlanTask task; task.id = static_cast<uint32_t>(i);
                    PlanInputPort port; port.port = 0; port.kind = kind; port.exchange = kind == PartitionReadKind::Narrow ? 0 : exchange_id;
                    for (size_t j = 0; j < producer.tasks.size(); ++j) {
                        if (kind == PartitionReadKind::Narrow && i != j) continue;
                        PlanInput ref; ref.producer = ProducerPartition{producer.id,producer.tasks[j].id,
                            kind == PartitionReadKind::Shuffle ? static_cast<uint32_t>(i) : 0u,continuation.result_port};
                        port.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(std::move(ref));
                    }
                    task.input_ports.push_back(std::move(port)); TaskOutputPort output; output.port = 0;
                    task.output_ports.push_back(output); consumer.tasks.push_back(std::move(task));
                }
                continuation.stages.push_back(consumer); continuation.result_stage = consumer_id; continuation.result_port = 0;
                const auto child_directory = paired_directory / std::to_string(static_cast<int>(kind)); fs::create_directory(child_directory);
                save_plan(child_directory/"execution.plan",continuation,"join-adaptive");
                auto child_views = paired_views;
                for (auto &view : child_views) view.statistics.plan_sha256 = fingerprint_local_file(child_directory/"execution.plan").sha256;
                check(!split_paired_skew_join_partitions(continuation,join->id,child_views[0],child_views[1],64));
                const auto remapped = split_skew_join_with_consumers(continuation,join->id,child_views[0],child_views[1],64);
                check(remapped && remapped->skew_consumers && remapped->revised_stages.size() == 2);
                const auto updated = std::find_if(remapped->plan.stages.begin(),remapped->plan.stages.end(),[&](const auto &s) {return s.id == consumer_id;});
                check(updated->tasks.size() == consumer.tasks.size() && encode_local_plan(*updated->local_plan) == encode_local_plan(*consumer.local_plan));
                for (size_t i = 0; i < updated->tasks.size(); ++i) {
                    const auto &task = updated->tasks[i];
                    check(task.id == consumer.tasks[i].id && task.input_ports[0].kind == kind &&
                        task.inputs.size() == (kind == PartitionReadKind::Narrow ? (i ? 1u : 4u) : 7u));
                    std::set<uint32_t> expected, actual;
                    const auto split_stage = std::find_if(remapped->plan.stages.begin(),remapped->plan.stages.end(),[&](const auto &s) {return s.id == join->id;});
                    for (size_t j = 0; j < split_stage->tasks.size(); ++j)
                        if (kind != PartitionReadKind::Narrow || remapped->task_groups[j][0] == consumer.tasks[i].inputs[0].producer->task_id)
                            expected.insert(split_stage->tasks[j].id);
                    for (const auto &ref : task.inputs) {
                        check(ref.producer->partition == (kind == PartitionReadKind::Shuffle ? i : 0u)); actual.insert(ref.producer->task_id);
                    }
                    check(actual == expected);
                }
                const auto remapped_wire = encode_plan(remapped->plan,"join-adaptive");
                {
                    StageOutputTracker outputs(continuation,"join-adaptive",child_views[0].statistics.plan_sha256,child_directory);
                    outputs.replace_unstarted_tasks(remapped->plan,remapped->revised_stages);
                    const auto producer=std::find_if(remapped->plan.stages.begin(),remapped->plan.stages.end(),
                        [&](const auto &s){return s.id==join->id;});
                    for(const auto &task:producer->tasks) {
                        ResultManifest manifest{{"join-adaptive",producer->id,task.id,0},producer->operation,{}};
                        for(const auto &port:task.output_ports)
                            for(uint32_t bucket=0;bucket<(port.layout==OutputLayout::Hash?port.buckets:1);++bucket)
                                manifest.outputs.push_back({bucket,child_directory/("selected-"+std::to_string(task.id)+"-"+
                                    std::to_string(port.port)+"-"+std::to_string(bucket)),1,10,port.port});
                        outputs.restore(tracked(manifest));
                    }
                    outputs.commit(producer->id);
                    for(const auto &task:updated->tasks)for(const auto &input:task.inputs) {
                        std::string digest;
                        check(!outputs.input(*input.producer,&digest).key.empty() && digest==std::string(64,'b'));
                    }
                    // A FetchFailed from an expanded consumer must invalidate
                    // the new producer, then become stale after its repair.
                    const auto &consumer_task=updated->tasks.front();
                    RemoteTask failed;failed.spec.identity={"join-adaptive",consumer_id,consumer_task.id,0};
                    for(const auto &input:consumer_task.inputs)failed.files.push_back(outputs.input(*input.producer));
                    const auto old_producer=std::find_if(continuation.stages.begin(),continuation.stages.end(),
                        [&](const auto &s){return s.id==producer->id;});
                    std::optional<uint32_t> added_input;
                    for(uint32_t i=0;i<consumer_task.inputs.size();++i)
                        if(std::none_of(old_producer->tasks.begin(),old_producer->tasks.end(),
                            [&](const auto &task){return task.id==consumer_task.inputs[i].producer->task_id;}))added_input=i;
                    check(added_input.has_value());
                    const auto lost_index=*added_input;
                    const auto ref=*consumer_task.inputs[lost_index].producer;
                    const auto lost=outputs.input_lost(failed,lost_index);
                    check(lost && lost->identity && lost->stage==producer->id);
                    auto repair=outputs.find(ref.stage_id,ref.task_id)->local;
                    const auto old=repair.identity;
                    check(outputs.invalidate(old) && outputs.missing(producer->id)==std::vector<uint32_t>{ref.task_id});
                    ++repair.identity.attempt_id;
                    for(auto &output:repair.outputs)output.path += ".repair";
                    outputs.restore(tracked(repair));outputs.commit(producer->id);
                    check(outputs.materialization(producer->id)->generation==2 && !outputs.invalidate(old));
                    check(!outputs.input_lost(failed,lost_index));
                    failed.files[lost_index]=outputs.input(ref);
                    check(outputs.input_lost(failed,lost_index)->identity==repair.identity);
                    auto foreign=failed;foreign.spec.identity.query_id="foreign";
                    rejects([&]{outputs.input_lost(foreign,lost_index);});
                    auto malformed=failed;malformed.files.clear();
                    rejects([&]{outputs.input_lost(malformed,lost_index);});
                    outputs.retire();
                    rejects([&]{outputs.replace_unstarted_tasks(remapped->plan,remapped->revised_stages);});
                }
                check(remapped_wire.rfind("CSPARK_EXECUTION_PLAN 8\n",0) == 0 && encode_plan(decode_plan(remapped_wire,"join-adaptive"),"join-adaptive") == remapped_wire);
                auto old_version = remapped_wire; old_version.replace(0,std::string("CSPARK_EXECUTION_PLAN 8").size(),"CSPARK_EXECUTION_PLAN 7");
                rejects([&] {decode_plan(old_version,"join-adaptive");});
                save_coalesced_result_plan(child_directory,continuation,child_views[0],*remapped,&child_views[1]);
                const auto replay = load_coalesced_result_plan(child_directory,continuation,"join-adaptive",paired_receipts);
                check(replay && encode_plan(*replay,"join-adaptive") == remapped_wire);
                if (kind == PartitionReadKind::Narrow) {
                    auto omitted = *remapped;
                    auto &task = std::find_if(omitted.plan.stages.begin(),omitted.plan.stages.end(),[&](const auto &s) {return s.id == consumer_id;})->tasks[0];
                    task.inputs.pop_back(); task.input_ports[0].inputs.pop_back(); validate_plan(omitted.plan);
                    const auto invalid_directory = child_directory/"omitted"; fs::create_directory(invalid_directory);
                    save_plan(invalid_directory/"execution.plan",continuation,"join-adaptive");
                    rejects([&] {save_coalesced_result_plan(invalid_directory,continuation,child_views[0],omitted,&child_views[1]);});
                    check(!fs::exists(invalid_directory/"result-coalescing.plan"));
                }
            }
        }
        paired_receipts.pop_back();
        rejects([&] {load_coalesced_result_plan(paired_directory,skew_plan,"join-adaptive",paired_receipts);});
    }
    check(decision && decision->task_groups.size() == 2 && decision->secondary_source &&
        decision->secondary_source->selected == views[1].statistics.selected && !decision->revised_stages.empty());
    rejects([&] { save_coalesced_result_plan(directory, plan, views[0], *decision); });
    auto wrong_binding = *decision; ++wrong_binding.secondary_source->generation;
    rejects([&] { save_coalesced_result_plan(directory, plan, views[0], wrong_binding, &views[1]); });
    save_coalesced_result_plan(directory, plan, views[0], *decision, &views[1]);
    const auto restored = load_coalesced_result_plan(directory, plan, "join-adaptive", receipts);
    check(restored && encode_plan(*restored, "join-adaptive") == encode_plan(decision->plan, "join-adaptive"));
    auto missing = receipts; missing.pop_back();
    rejects([&] { load_coalesced_result_plan(directory, plan, "join-adaptive", missing); });
    auto incomplete = receipts; incomplete.back().selected->outputs.pop_back();
    rejects([&] { load_coalesced_result_plan(directory, plan, "join-adaptive", incomplete); });
    const auto revised = std::find_if(decision->plan.stages.begin(), decision->plan.stages.end(), [&](const auto &s) { return s.id == join->id; });
    check(revised->tasks.size() == 2);
    for (const auto &task : revised->tasks) {
        std::set<uint32_t> left, right;
        for (auto index : task.input_ports[0].inputs) left.insert(task.inputs[index].producer->partition);
        for (auto index : task.input_ports[1].inputs) right.insert(task.inputs[index].producer->partition);
        check(left == right && left.size() == 2);
    }
    check(!coalesce_join_partitions(plan, join->id, views[0], views[1], 1));
    auto bad = views[1]; bad.statistics.port_partitions.begin()->second.stored_bytes++;
    rejects([&] { coalesce_join_partitions(plan, join->id, views[0], bad, producers*20+1); });
    bad = views[1]; bad.blocks.pop_back();
    rejects([&] { coalesce_join_partitions(plan, join->id, views[0], bad, producers*20+1); });
    bad = views[1]; bad.statistics.plan_sha256 = std::string(64, 'b');
    rejects([&] { coalesce_join_partitions(plan, join->id, views[0], bad, producers*20+1); });
    auto mispaired = plan;
    auto &j = *std::find_if(mispaired.stages.begin(), mispaired.stages.end(), [&](const auto &s) { return s.id == join->id; });
    const auto right_port = j.tasks[0].input_ports[1].port;
    const auto &a = *std::find_if(j.tasks[0].input_ports.begin(), j.tasks[0].input_ports.end(), [&](const auto &p) { return p.port == right_port; });
    const auto &b = *std::find_if(j.tasks[1].input_ports.begin(), j.tasks[1].input_ports.end(), [&](const auto &p) { return p.port == right_port; });
    check(a.inputs.size() == b.inputs.size());
    for (size_t i = 0; i < a.inputs.size(); ++i) std::swap(j.tasks[0].inputs[a.inputs[i]], j.tasks[1].inputs[b.inputs[i]]);
    check(!coalesce_join_partitions(mispaired, join->id, views[0], views[1], producers*20+1));
}
int main() {
    try {
        {
            const auto path=std::filesystem::temp_directory_path()/("cspark-scan-policy-"+std::to_string(getpid())+".parquet");
            TableDefinition source({path,path},{{1,"k",{},true}});
            source.file_statistics[path.string()]=TableStatistics{8,160};
            source.file_row_groups[path.string()]={{0,4,80},{4,4,80}};
            ScanPlanningOptions scan;scan.max_partition_bytes=100;scan.open_cost_bytes=0;
            const auto ranges=plan_source_partitions(source,scan);
            check(ranges.target_bytes==100 && ranges.groups.size()==4 && !ranges.reason.empty());
            unsigned lower=0,upper=0;
            for(const auto &group:ranges.groups) {
                check(group.size()==1 && group[0].range && group[0].file==path);
                lower+=*group[0].range==ParquetReadRange{0,4};upper+=*group[0].range==ParquetReadRange{4,8};
            }
            check(lower==2 && upper==2); // Preserve repeated physical-file occurrences.
            auto collision=source;collision.schema[0].name="FILE_ROW_NUMBER";
            const auto whole=plan_source_partitions(collision,scan);
            check(whole.groups.size()==2 && !whole.groups[0][0].range && !whole.groups[1][0].range);
            auto unknown=source;unknown.file_statistics.clear();unknown.file_row_groups.clear();
            const auto unknown_plan=plan_source_partitions(unknown,scan);
            check(unknown_plan.groups.size()==2 && !unknown_plan.groups[0][0].range);
            auto invalid=source;invalid.file_row_groups[path.string()][1].row_start=5;
            rejects([&]{(void)plan_source_partitions(invalid,scan);});
            TableDefinition empty({},source.schema);empty.empty_source=true;
            const auto empty_plan=plan_source_partitions(empty,scan);
            check(empty_plan.groups.size()==1 && empty_plan.groups[0].size()==1 && empty_plan.groups[0][0].empty);
        }
        {
            BoundPlan plan;plan.format_version=5;plan.graph=BoundOperatorGraph{};auto &local=plan.graph->operators;local.version=63;
            LocalPlanNode series;series.id=1;series.kind=LocalNodeKind::IntegerSeries;series.schema={{1,"v",{},false}};series.expressions={integer_expression(1),integer_expression(3),integer_expression(0)};
            LocalPlanNode limit;limit.id=2;limit.kind=LocalNodeKind::Limit;limit.schema=series.schema;limit.children={1};limit.limit=0;
            local.nodes={series,limit};local.outputs={{0,2,true}};plan.graph->shared_roots={1};
            const auto original=encode_bound_plan(plan);
            for(bool enabled:{false,true}){
                RelationalOptimizerOptions options;options.enabled=enabled;
                const auto compiled=compile_bound_graph(plan,{},3,JoinStrategy::Auto,{},options);
                validate_relational_compilation(compiled);bool empty=false,generated=false;
                for(const auto &stage:compiled.plan.stages)for(const auto &task:stage.tasks){const auto &fragment=task.local_plan?*task.local_plan:*stage.local_plan;
                    for(const auto &node:fragment.nodes){empty|=node.kind==LocalNodeKind::Empty;generated|=node.kind==LocalNodeKind::IntegerSeries;}}
                check(empty && !generated && encode_bound_plan(plan)==original);
            }
            LocalPlanNode united;united.id=3;united.kind=LocalNodeKind::UnionAll;united.schema=series.schema;united.children={2,1};local.nodes.push_back(united);local.outputs[0].node=3;
            RelationalOptimizerOptions options;options.enabled=false;const auto selected=plan_bound_graph(plan,{},3,JoinStrategy::Auto,options);
            bool generated=false;for(const auto &op:selected.graph.operators)for(const auto &node:op.computation.nodes)generated|=node.kind==LocalNodeKind::IntegerSeries;
            check(generated); // A live second reference still demands the shared generator.
        }
        {
            using adaptive_comparison_detail::Comparison;
            LocalPlanNode node;node.range_frame=LocalRangeFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,integer_expression(2),decimal_expression("0.005")};
            auto copy=node;check(Comparison::same(node,copy));
            copy.range_frame.reset();check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->start=LocalWindowBoundary::CurrentRow;check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->end_offset=decimal_expression("0.006");check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->start_offset=integer_expression(3);check(!Comparison::same(node,copy));
            node.range_frame->start_calendar=LocalCalendarOffset{1,-30,7,0};copy=node;check(Comparison::same(node,copy));
            copy.range_frame->start_calendar->months=2;check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->start_calendar->days=-29;check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->start_calendar->micros=8;check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->start_calendar->infinity=1;check(!Comparison::same(node,copy));
            copy=node;copy.range_frame->end_calendar=LocalCalendarOffset{};check(!Comparison::same(node,copy));
        }

        tracker_ports();
        adaptive_diagnostic_contract();
        adaptive_coalescing();
        native_adaptive_contracts();
        native_range_contracts();
        adaptive_join_coalescing();
        tracker_table_handoff();
        const Schema schema{{1, "key", {}, true}, {2, "value", {}, true}};
        const std::vector<PlanInput> inputs{{"/tmp/source-a.parquet", {}}, {"/tmp/source-b.parquet", {}}};
        // Saved legacy execution plans remain decodable, but no second graph
        // compiler exists. Build the historical tracker fixture explicitly.
        ExecutionPlan coalesced_plan;coalesced_plan.partition_count=4;
        coalesced_plan.partition_rule=PartitionRule::DuckDBHash;coalesced_plan.result_stage=11;
        PlanStage map;map.id=7;map.operation=TaskOperation::HashProject;map.legacy.input_schema=schema;
        map.legacy.output_schema=schema;map.legacy.local_sql="SELECT * FROM input";map.legacy.partition_key="key";map.legacy.dataset_input=DatasetInputKind::Source;
        for(uint32_t i=0;i<inputs.size();++i)map.tasks.push_back({i,{inputs[i]}, {0, 0}});
        PlanStage merge;merge.id=11;merge.operation=TaskOperation::ScanProject;merge.legacy.input_schema=schema;
        merge.legacy.output_schema=schema;merge.legacy.local_sql="SELECT * FROM input";
        merge.legacy.dataset_input=DatasetInputKind::HashExchange;merge.legacy.explicit_read_sets=true;
        for(uint32_t i=0;i<2;++i) {
            PlanTask task;task.id=i;task.legacy.output_partition=i;
            for(uint32_t producer=0;producer<2;++producer)for(uint32_t bucket:{i,i+2})
                task.inputs.push_back({{},ProducerPartition{7,producer,bucket}});
            merge.tasks.push_back(task);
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
            ResultManifest manifest{{"q", 7, task, 0}, TaskOperation::HashProject, {}};
            for (uint32_t bucket = 0; bucket < 4; ++bucket)
                manifest.outputs.push_back({bucket, "/tmp/map-" + std::to_string(task) + "-" + std::to_string(bucket), bucket, 10});
            selected.push_back(manifest);
        }
        tracker_contract(coalesced_plan,selected);
        check(!runtime.ready(7));
        const auto &materialized = runtime.commit(7, selected);
        check(materialized.generation == 1 && materialized.blocks.size() == 8 &&
            materialized.statistics.partitions.at(3).rows == 6);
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
        auto legacy = cspark::legacy::scan_plan({"/tmp/legacy.parquet"}, 2);
        check(encode_plan(legacy, "legacy").find("CSPARK_EXECUTION_PLAN 1") == 0);
        check(decode_plan(encode_plan(legacy, "legacy"), "legacy").stages[0].legacy.dataset_input == DatasetInputKind::None);
        auto bad_contract = coalesced_plan;
        bad_contract.stages[1].legacy.dataset_input = DatasetInputKind::Gather;
        rejects([&] { decode_plan(encode_plan(bad_contract, "q"), "q"); });
        // Data definitions are independent of source splitting and RDD domains.
        DatasetGraph data;
        data.datasets={{1,schema,TableDefinition({"/tmp/source-a.parquet","/tmp/source-b.parquet"},schema)},
            {2,schema,{}},{3,schema,{}}};data.result_dataset=3;
        LocalPlan identity;identity.inputs={{0,schema}};
        LocalPlanNode input;input.schema=schema;identity.nodes={input};identity.outputs={{0,0,true}};
        data.operators={{1,identity,{{1,0,DataDistribution::Hash,1}},{{0,2}}},
            {2,identity,{{2,0,DataDistribution::Preserve,0}},{{0,3}}}};
        validate_dataset_graph(data);
        const auto rdds=plan_rdds(data,4);
        check(rdds.rdds.size()==3 && rdds.rdds[0].source_partitions.size()==2 && rdds.rdds.back().partitions.size()==4);
        check(rdds.rdds.back().dataset_id==3 && data.datasets[0].source->files.size()==2);
        const auto planned=compile_rdd_graph(rdds);
        check(planned.stages.size()==2 && planned.stages[0].tasks.size()==4);
        {
            // A deep fragment with a repeated child must retain one producer
            // and two bag-union references, regardless of wire node order.
            auto deep=identity;uint32_t previous=0;
            for(uint32_t level=1;level<=64;++level) {
                LocalPlanNode project;project.id=level;project.kind=LocalNodeKind::Project;project.children={previous};project.schema=schema;
                for(const auto &field:schema)project.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}));
                deep.nodes.push_back(std::move(project));previous=level;
            }
            LocalPlanNode united;united.id=65;united.kind=LocalNodeKind::UnionAll;united.children={previous,previous};united.schema=schema;
            deep.nodes.push_back(united);deep.outputs={{0,65,true}};std::reverse(deep.nodes.begin(),deep.nodes.end());
            DatasetGraph graph;graph.datasets={data.datasets.front(),{2,schema,{}}};graph.result_dataset=2;
            graph.operators={{1,deep,{{1,0,DataDistribution::Preserve,0}},{{0,2}}}};
            const auto compiled=compile_rdd_graph(plan_rdds(graph,2));check(compiled.stages.size()==1);
            const auto &fragment=*compiled.stages.front().local_plan;check(fragment.nodes.size()==66);
            const auto output=std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==fragment.outputs.front().node;});
            check(output!=fragment.nodes.end() && output->kind==LocalNodeKind::UnionAll && output->children.size()==2 && output->children[0]==output->children[1]);
            check(encode_plan(decode_plan(encode_plan(compiled,"deep"),"deep"),"deep")==encode_plan(compiled,"deep"));
        }
        // Changing execution parallelism leaves the table-style data graph intact.
        check(plan_rdds(data,2).rdds.back().partitions.size()==2);
        auto bad_data=data;bad_data.operators[1].inputs[0].dataset_id=3;
        rejects([&]{plan_rdds(bad_data);});
        bad_data=data;bad_data.datasets[1].schema[0].name="wrong";
        rejects([&]{plan_rdds(bad_data);});
        auto bad_rdd=rdds;bad_rdd.operators[0].inputs[0].partition_map={{0,{0,1}},{1,{1,2,3}},{2,{2}},{3,{3}}};
        rejects([&]{compile_rdd_graph(bad_rdd);});
        bad_rdd=rdds;bad_rdd.rdds.back().partitions={9};
        rejects([&]{compile_rdd_graph(bad_rdd);});
        data.datasets[0].source=TableDefinition({},schema);data.datasets[0].source->empty_source=true;
        const auto empty_plan=compile_rdd_graph(plan_rdds(data,2));
        check(std::any_of(empty_plan.stages.begin(),empty_plan.stages.end(),[](const auto &stage){return stage.tasks[0].inputs[0].empty;}));
        std::cout << "PASS dataset dependency expansion and validation\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
