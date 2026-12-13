#include "gtest_runner.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/plan_task_fixture.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/master/materialization.hpp"
#include "lemo/master/output_tracker.hpp"
#include "lemo/master/shuffle_manager.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <iostream>
#include <stdexcept>
#include <algorithm>
#include <fstream>
#include <tuple>
#include <sstream>
#include <unistd.h>

using namespace lemo;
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
    SelectedTaskOutput value{manifest,{}, {{"127.0.0.1",9001},"worker-a","registration-a",2}, {}};
    for (const auto &file:manifest.outputs) {
        const auto key=remote_task_key(manifest.identity)+output_suffix(file.port,file.partition);
        value.sources.push_back({value.worker.endpoint,key,file.bytes,{"127.0.0.1",9002},"mirror-"+key,InputOrigin::ExchangeOutput});
        value.sha256.push_back(std::string(64,'b'));
    }
    return value;
}
void shuffle_plan_adoption(const ExecutionPlan &plan) {
    const auto snapshot=make_plan_snapshot(plan,"q");
    ShuffleManager manager(snapshot);
    const auto *producer=&manager.exchange(1);
    const auto original_producers=producer->producers;
    // Replanning the consumer's read domain does not replace its already
    // registered producer or reinterpret that producer's buckets.
    auto coalesced=plan;
    auto &consumer=coalesced.stages.back();
    for(const auto &input:consumer.tasks.back().inputs) {
        consumer.tasks.front().input_ports.front().inputs.push_back(uint32_t(consumer.tasks.front().inputs.size()));
        consumer.tasks.front().inputs.push_back(input);
    }
    consumer.tasks.resize(1);
    validate_plan(coalesced);
    auto read_only=manager.prepare_adoption(coalesced,{11});
    check(&manager.exchange(1)==producer);
    auto stale=manager.prepare_adoption(plan,{11});
    auto moved=std::move(read_only);
    rejects([&]{manager.adopt_plan(std::move(read_only));});
    manager.adopt_plan(std::move(moved));
    check(&manager.exchange(1)==producer && producer->producers==original_producers && producer->buckets==4);
    rejects([&]{manager.adopt_plan(std::move(stale));});
    ShuffleManager foreign(snapshot);
    auto wrong_owner=foreign.prepare_adoption(plan,{11});
    rejects([&]{manager.adopt_plan(std::move(wrong_owner));});

    auto changed=plan;
    changed.stages.front().tasks.back().id=9;
    for(auto &task:changed.stages.back().tasks)for(auto &input:task.inputs)
        if(input.producer && input.producer->task_id==1)input.producer->task_id=9;
    validate_plan(changed);
    rejects([&]{(void)manager.prepare_adoption(changed,{11});});
    check(&manager.exchange(1)==producer && producer->producers==original_producers);
    auto producer_change=manager.prepare_adoption(changed,{7,11});
    check(&manager.exchange(1)==producer && producer->producers==original_producers);
    manager.adopt_plan(std::move(producer_change));
    check(manager.exchange(1).producers==std::set<uint32_t>({0,9}));

    // A never-started producer may be replaced by a new Stage/Exchange; the
    // caller supplies the certified revised/retired domain, as for source AQE.
    auto replaced=changed;
    replaced.stages.front().id=8;
    replaced.stages.front().exchanges.front().id=9;
    for(auto &task:replaced.stages.back().tasks) {
        for(auto &input:task.inputs)if(input.producer)input.producer->stage_id=8;
        task.input_ports.front().exchange=9;
    }
    validate_plan(replaced);
    rejects([&]{(void)manager.prepare_adoption(replaced,{8,11});});
    auto successor=manager.prepare_adoption(replaced,{8,11},{7});
    manager.adopt_plan(std::move(successor));
    check(manager.layout(7,0)==nullptr && manager.layout(8,0)==&manager.exchange(9));
    rejects([&]{(void)manager.exchange(1);});
    rejects([&]{(void)manager.prepare_adoption(replaced,{8,8,11});});
    rejects([&]{(void)manager.prepare_adoption(replaced,{8,11},{8});});
    auto duplicate=replaced;duplicate.stages.back().exchanges=replaced.stages.front().exchanges;
    rejects([&]{(void)manager.prepare_adoption(duplicate,{8,11});});
    auto retired=manager.prepare_adoption(replaced,{11});
    manager.retire();
    rejects([&]{manager.adopt_plan(std::move(retired));});
    manager.release();
    rejects([&]{(void)manager.prepare_adoption(replaced,{11});});

    // A new SQL Job's manager replacement must not accept an old layout token.
    ShuffleManager next(snapshot);
    auto old_job=next.prepare_adoption(plan,{11});
    next=ShuffleManager(snapshot);
    rejects([&]{next.adopt_plan(std::move(old_job));});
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
    ShuffleManager shared_shuffle(make_plan_snapshot(plan,"q"));
    for (const auto &part : plan.stages) for (const auto &edge : part.exchanges) {
        const auto &value = shared_shuffle.exchange(edge.id);
        const auto &expected = shuffle.exchange(edge.id);
        check(value.stage == expected.stage && value.port == expected.port && value.kind == expected.kind &&
            value.buckets == expected.buckets && value.producers == expected.producers);
    }
    rejects([&]{ShuffleManager missing{std::shared_ptr<const ExecutionPlanSnapshot>{}};});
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
    const auto shared_view = *view;
    const auto *selected_manifest = &tracker.selected(stage,ref.task_id)->local;
    const auto shared_manifest = std::find_if(shared_view.blocks.producers.begin(), shared_view.blocks.producers.end(),
        [&](const auto &manifest) { return manifest.get() == selected_manifest; });
    check(shared_manifest != shared_view.blocks.producers.end());
    const auto first_block = *shared_view.blocks.begin();
    check(&first_block.output == &shared_view.blocks.producers.front()->outputs.front());
    const auto *indexed=tracker.selected(stage,ref.task_id);
    check(indexed->output_indices.size()==indexed->local.outputs.size());
    for(size_t i=0;i<indexed->local.outputs.size();++i) {
        const auto &output=indexed->local.outputs[i];
        check(indexed->output_index(output.port,output.partition)==i);
    }
    const auto consumer1=tracker.block(ref),consumer2=tracker.block(ref);
    const auto resolved = resolver.block(ref);
    check(resolved && resolved->producer == consumer1->producer &&
        resolved->source.key == consumer1->source.key);
    const auto rejects_layout = [&](const ProducerPartition &invalid, const char *message) {
        try {
            (void)resolver.block(invalid);
        } catch (const std::invalid_argument &error) {
            check(std::string(error.what()) == message);
            return;
        }
        check(false);
    };
    rejects_layout({stage, 99, ref.partition, ref.port}, "shuffle: unknown producing task");
    rejects_layout({stage, ref.task_id, shuffle.exchange(1).buckets, ref.port},
        "shuffle: bucket outside Exchange layout");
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
    check((*shared_manifest)->identity == first.local.identity && shared_view.blocks.size()==8);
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
    OutputTracker fenced(plan, "q", std::string(64, 'a'));
    check(fenced.register_selected(first) && fenced.register_selected(second));
    check(fenced.complete(stage)->generation == 1);
    rejects([&] { fenced.register_selected(replacement); });
    check(fenced.selected(stage, ref.task_id)->local.identity == first.local.identity &&
        fenced.epoch() == 2 && fenced.materialization(stage)->generation == 1);

    OutputTracker latest_only(plan, "q", std::string(64, 'a'));
    check(latest_only.register_selected(replacement));
    check(latest_only.invalidate(replacement.local.identity));
    rejects([&] { latest_only.register_selected(first); });
    check(!latest_only.selected(stage, ref.task_id) && !latest_only.ready(stage) && latest_only.epoch() == 2);
    // Rebuild accepts only caller-verified records; runtime generations are not evidence.
    OutputTracker restored(plan,"q",std::string(64,'a'));
    restored.register_selected(replacement);restored.register_selected(second);
    check(restored.complete(stage)->generation==1 && restored.block(ref)->sha256==tracker.block(ref)->sha256);
    std::weak_ptr<const ResultManifest> released = restored.materialization(stage)->blocks.producers.front();
    restored.release(); restored.release();
    check(released.expired());
    rejects([&] { restored.block(ref); });
    rejects([&] { restored.register_selected(replacement); });
}

void tracker_input_snapshot(const ExecutionPlan &plan, const std::vector<ResultManifest> &manifests) {
    OutputTracker tracker(plan, "q", std::string(64, 'a'));
    const auto producer = manifests.front().identity.stage_id;
    const auto consumer = plan.stages.back().id;
    rejects([&]{tracker.inputs(consumer);});
    for (const auto &manifest : manifests) tracker.register_selected(tracked(manifest));
    tracker.complete(producer);
    auto inputs = tracker.inputs(consumer);
    check(inputs.size() == manifests.size());
    const auto key = std::make_pair(producer, manifests.front().identity.task_id);
    const auto old = inputs.at(key);
    check(old.get() == tracker.selected(key.first, key.second));
    const auto epoch = tracker.epoch();
    check(tracker.invalidate(old->local.identity));
    rejects([&]{tracker.inputs(consumer);});
    auto replacement = manifests.front(); ++replacement.identity.attempt_id;
    tracker.register_selected(tracked(replacement)); tracker.complete(producer);
    auto current = tracker.inputs(consumer);
    check(current.size() == inputs.size() && current.at(key)->local.identity == replacement.identity &&
        old->local.identity == manifests.front().identity && tracker.epoch() == epoch + 2);
    tracker.release();
    check(inputs.at(key) == old && current.at(key)->local.identity == replacement.identity);
    rejects([&]{tracker.inputs(consumer);});
}

void tracker_job_rebinding(const ExecutionPlan &plan, const std::vector<ResultManifest> &manifests) {
    OutputTracker tracker(make_plan_snapshot(plan, "q"), "q", std::string(64, 'a'));
    const auto stage = manifests.front().identity.stage_id;
    for (const auto &manifest : manifests) tracker.register_selected(tracked(manifest));
    tracker.complete(stage);
    const auto snapshot = tracker.materialization_snapshot(stage);
    const auto epoch = tracker.epoch();
    rejects([&]{tracker.begin_job({});});
    rejects([&]{tracker.begin_job(make_plan_snapshot(plan, "foreign"));});
    check(tracker.ready(stage) && tracker.materialization_snapshot(stage) == snapshot && tracker.epoch() == epoch);
    auto next = plan; ++next.stages.back().id; next.result_stage = next.stages.back().id;
    tracker.begin_job(make_plan_snapshot(next, "q"));
    check(!tracker.ready(stage) && tracker.selected_count(stage) == manifests.size() && tracker.epoch() == epoch);
    check(tracker.complete(stage)->generation == snapshot->generation + 1);
    check(snapshot->blocks.size() == 8 && snapshot->generation == 1);
    tracker.release();
    rejects([&]{tracker.begin_job(make_plan_snapshot(plan, "q"));});
}

void tracker_location_rejections(const ExecutionPlan &plan, const std::vector<ResultManifest> &manifests) {
    OutputTracker tracker(plan, "q", std::string(64, 'a'));
    const auto valid = tracked(manifests.front());
    const auto stage = valid.local.identity.stage_id;
    std::vector<SelectedTaskOutput> invalid;
    auto bad = valid; bad.worker.incarnation.clear(); invalid.push_back(bad);
    bad = valid; bad.worker.endpoint.port = 0; invalid.push_back(bad);
    bad = valid; bad.sha256[0] = std::string(64, 'G'); invalid.push_back(bad);
    bad = valid; bad.sources[0].owner.port++; invalid.push_back(bad);
    bad = valid; bad.sources[0].key += "-foreign"; invalid.push_back(bad);
    bad = valid; bad.sources[0].fallback.port = 0; invalid.push_back(bad);
    for (const auto &candidate : invalid) {
        rejects([&]{tracker.register_selected(candidate);});
        check(tracker.epoch() == 0 && tracker.selected_count(stage) == 0 && !tracker.ready(stage));
    }
    check(tracker.register_selected(valid));
    for (auto candidate : {valid}) {
        candidate.worker.registration += "-changed";
        rejects([&]{tracker.register_selected(candidate);});
        check(tracker.epoch() == 1 && tracker.selected_count(stage) == 1 &&
            tracker.selected(stage, valid.local.identity.task_id)->worker.registration == valid.worker.registration);
    }
    check(!tracker.register_selected(valid) && tracker.epoch() == 1);
}

void tracker_snapshot_lifetime(const ExecutionPlan &plan, const std::vector<ResultManifest> &manifests) {
    OutputTracker tracker(plan, "q", std::string(64, 'a'));
    for (const auto &manifest : manifests) tracker.register_selected(tracked(manifest));
    const auto stage = manifests.front().identity.stage_id;
    tracker.complete(stage);
    auto snapshot = tracker.materialization_snapshot(stage);
    check(snapshot && snapshot->blocks.size() == 8 && snapshot->generation == 1);
    const auto epoch = tracker.epoch();
    std::weak_ptr<const ResultManifest> old = snapshot->blocks.producers.front();
    check(tracker.invalidate(manifests.front().identity));
    check(!tracker.ready(stage) && snapshot->blocks.size() == 8 &&
        snapshot->blocks.producers.front()->identity == manifests.front().identity);
    auto replacement = manifests.front();
    ++replacement.identity.attempt_id;
    check(tracker.register_selected(tracked(replacement)));
    check(tracker.complete(stage)->generation == 2 && tracker.epoch() == epoch + 2);
    check(snapshot->generation == 1 && snapshot->blocks.producers.front()->identity == manifests.front().identity);
    tracker.release();
    check(!old.expired() && snapshot->blocks.size() == 8);
    snapshot.reset();
    check(old.expired());
    std::cout << "PASS immutable materialization snapshot survives invalidation replacement and owner release\n";
}

void tracker_table_handoff() {
    auto plan=lemo::test::native_partitioned_scan({"/tmp/source"},1);
    auto &stage=plan.stages[0];stage.exchanges.clear();stage.tasks[0].output_ports={{0,OutputLayout::Single,1,0,0}};stage.table_output=TableOutput{0,raw_schema()};
    OutputTracker tracker(plan,"q",std::string(64,'a'));
    ResultManifest manifest{{"q",stage.id,stage.tasks[0].id,0},{{0,"/objects/table",1,30}},true};
    auto value=tracked(manifest);
    auto bad=value;bad.sources[0].bytes++;
    rejects([&]{tracker.register_selected(bad);});
    tracker.register_selected(value);
    check(!tracker.complete(stage.id) && tracker.ready(stage.id) && !tracker.materialization(stage.id));
    check(tracker.stage_outputs(stage.id)[0].sources.size()==1);
    rejects([&]{tracker.block({stage.id,manifest.identity.task_id,0,0});});
}

}

void native_range_contracts() {
    const Schema data{{1,"k",{},true}},bounds{{1,"lo",{},true},{2,"hi",{},true}},routed{{1,"k",{},true},{2,"bucket",{},false}};
    const auto fragment=[](Schema output,std::vector<NativeTaskSource> sources){NativeTaskFragment f;f.format_version=2;f.engine_version="v2.0.0";f.build_id=native_fragment_build_id;f.payload="range-master-contract";f.sources=std::move(sources);f.output_schema=std::move(output);f.partitioning={NativePartitionScope::RowLocal,{}};return f;};
    ExecutionPlan plan;plan.partition_count=2;plan.partition_rule=PartitionRule::DuckDBHash;plan.result_stage=4;
    PlanStage evaluated;evaluated.id=1;evaluated.native_fragment=fragment(data,{{1,"evaluated",data}});evaluated.exchanges={{1,0,ExchangeKind::Gather,1,0}};
    for(uint32_t id=0;id<2;++id){PlanTask task;task.id=id;PlanInput input;input.uri="file:///tmp/native-range-"+std::to_string(id);task.inputs={input};task.input_ports={{1,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};evaluated.tasks.push_back(task);}plan.stages.push_back(evaluated);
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

TEST(Dataset, CoalesceTargetsAndBoundaries) {
    constexpr uint64_t mib = 1024 * 1024;
    check(coalesce_group_parallelism({90,10},16) == std::vector<uint32_t>({14,2}));
    check(coalesce_group_parallelism({0,0},16) == std::vector<uint32_t>({16,16}));
    check(coalesce_group_parallelism({UINT64_MAX,UINT64_MAX},16) == std::vector<uint32_t>({8,8}));
    check(coalesce_shuffle_targets({32*mib},64*mib,mib,16) == std::vector<uint64_t>({2*mib}));
    check(coalesce_shuffle_targets({32*mib},64*mib,mib,4) == std::vector<uint64_t>({8*mib}));
    check(coalesce_shuffle_targets({mib,0},64*mib,mib,16) == std::vector<uint64_t>({mib,mib}));
    check(coalesce_shuffle_targets({1024*mib},64*mib,mib,1) == std::vector<uint64_t>({64*mib}));
    check(coalesce_shuffle_targets({UINT64_MAX},UINT64_MAX,1,2) == std::vector<uint64_t>({uint64_t(1)<<63}));
    check(coalesce_shuffle_boundaries(std::vector<uint64_t>(16,2*mib),2*mib,mib).size()==17);
    rejects([&] { coalesce_shuffle_targets({1},0,1,1); });
    rejects([&] { coalesce_shuffle_targets({1},1,0,1); });
    rejects([&] { coalesce_group_parallelism({1},0); });

    check(coalesce_shuffle_boundaries({10,0,90,20,0},100,0) == std::vector<uint32_t>({0,3,5}));
    check(coalesce_shuffle_boundaries({0,0,0},100,0) == std::vector<uint32_t>({0,3}));
    check(coalesce_shuffle_boundaries({100,110,100},100,0) == std::vector<uint32_t>({0,1,2,3}));
    check(coalesce_shuffle_boundaries({64,1,64},64,2) == std::vector<uint32_t>({0,1,3}));
    check(coalesce_shuffle_boundaries({64,1},64,2) == std::vector<uint32_t>({0,2}));
    rejects([&] { coalesce_shuffle_boundaries({1},0,0); });
}

TEST(Dataset, NativeRange) {
    native_range_contracts();
}

TEST(Dataset, TrackerTableHandoff) {
    tracker_table_handoff();
}

void selected_output_contract(const std::string &scenario) {
    const Schema schema{{1, "key", {}, true}, {2, "value", {}, true}};
    const std::vector<PlanInput> inputs{{"file:///tmp/source-a.parquet", {}}, {"file:///tmp/source-b.parquet", {}}};
    ExecutionPlan coalesced_plan;coalesced_plan.partition_count=4;coalesced_plan.result_stage=11;
    const TableDefinition source({inputs[0].uri.substr(7),inputs[1].uri.substr(7)},schema);
    const auto fragment=lemo::test::fixed_task_fragment(
        lemo::test::scan_query_fixture("coalesced_input",source),{{"coalesced_input",source}});
    check(fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.sources.size()==1);
    const auto input_port=fragment.sources.front().port;
    PlanStage map;map.id=7;map.native_fragment=fragment;map.exchanges={{1,0,ExchangeKind::Hash,4,1}};
    for(uint32_t i=0;i<inputs.size();++i) {
        auto task=lemo::test::source_task(i,{inputs[i]},{0,OutputLayout::Hash,4,0,1});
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
    shuffle_plan_adoption(coalesced_plan);
    check(encode_plan(decode_plan(encode_plan(coalesced_plan,"q"),"q"),"q")==encode_plan(coalesced_plan,"q"));
    auto split=coalesced_plan;std::swap(split.stages[1].tasks[0].inputs[0],split.stages[1].tasks[1].inputs[0]);
    rejects([&]{validate_plan(split);});
    auto incomplete=coalesced_plan;incomplete.stages[1].tasks[0].inputs.pop_back();
    rejects([&]{validate_plan(incomplete);});
    OutputTracker runtime(coalesced_plan, "q", std::string(64, 'a'));
    std::vector<ResultManifest> selected;
    for (uint32_t task = 0; task < 2; ++task) {
        ResultManifest manifest{{"q", 7, task, 0}, {}};
        for (uint32_t bucket = 0; bucket < 4; ++bucket)
            manifest.outputs.push_back({bucket, "/tmp/map-" + std::to_string(task) + "-" + std::to_string(bucket), bucket, 10});
        selected.push_back(manifest);
    }
    if (scenario == "inputs") { tracker_input_snapshot(coalesced_plan, selected); return; }
    if (scenario == "job") { tracker_job_rebinding(coalesced_plan, selected); return; }
    if (scenario == "locations") { tracker_location_rejections(coalesced_plan, selected); return; }
    tracker_snapshot_lifetime(coalesced_plan, selected);
    if (scenario == "snapshot") return;
    tracker_contract(coalesced_plan,selected);
    check(!runtime.ready(7));
    for (const auto &manifest : selected) runtime.register_selected(tracked(manifest));
    const auto &materialized = *runtime.complete(7);
    check(materialized.generation == 1 && materialized.blocks.size() == 8 &&
        materialized.statistics.port_partitions.at({0,3}).rows == 6);
    check(runtime.complete(7)->generation == 1);
    auto changed = selected; changed[0].outputs[0].bytes++;
    rejects([&] { runtime.register_selected(tracked(changed.front())); });
    check(runtime.materialization(7)->generation == 1);
    check(!runtime.invalidate({"q", 7, 0, 9}));
    check(runtime.invalidate(selected[0].identity) && !runtime.ready(7));
    rejects([&] { runtime.register_selected(tracked(selected.front())); });
    selected[0].identity.attempt_id = 1;
    runtime.register_selected(tracked(selected.front()));
    check(runtime.complete(7)->generation == 2);
    check(!runtime.invalidate({"q", 7, 0, 0}));
}

TEST(Dataset, SelectedOutputGenerationAndInvalidation) { selected_output_contract("all"); }
TEST(Dataset, SnapshotLifetime) { selected_output_contract("snapshot"); }

TEST(Dataset, InputSnapshot) { selected_output_contract("inputs"); }
TEST(Dataset, JobRebinding) { selected_output_contract("job"); }
TEST(Dataset, LocationRejections) { selected_output_contract("locations"); }

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
