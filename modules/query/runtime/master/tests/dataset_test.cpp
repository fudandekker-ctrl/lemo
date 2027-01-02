#include "gtest_runner.hpp"
#include "../src/query/coalesce_groups.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/plan_task_fixture.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/common/fingerprint.hpp"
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
#include <exception>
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
    // The old non-Exchange result Stage was dropped by begin_job.
    rejects([&]{tracker.selected_count(plan.result_stage);});
    rejects([&]{tracker.selected(plan.result_stage, 0);});
    tracker.release();
    rejects([&]{tracker.selected_count(stage);});
    rejects([&]{tracker.selected(stage, manifests.front().identity.task_id);});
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
    check(!tracker.try_complete(stage.id) && !tracker.ready(stage.id));
    tracker.register_selected(value);
    const auto first = tracker.try_complete(stage.id);
    check(first && first->newly_ready && !first->materialization && tracker.ready(stage.id));
    const auto repeated = tracker.try_complete(stage.id);
    check(repeated && !repeated->newly_ready && !repeated->materialization);
    check(!tracker.complete(stage.id) && tracker.ready(stage.id) && !tracker.materialization(stage.id));
    check(tracker.stage_outputs(stage.id)[0].sources.size()==1);
    rejects([&]{tracker.block({stage.id,manifest.identity.task_id,0,0});});
}

}

void native_range_contracts() {
    const StorageSchema data{{1,"k",{},true}},bounds{{1,"lo",{},true},{2,"hi",{},true}},routed{{1,"k",{},true},{2,"bucket",{},false}};
    const auto fragment=[](StorageSchema output,std::vector<NativeTaskSource> sources){NativeTaskFragment f;f.format_version=2;f.engine_version="v2.0.0";f.build_id=native_fragment_build_id;f.payload="range-master-contract";f.sources=std::move(sources);f.output_schema=std::move(output);f.partitioning={NativePartitionScope::RowLocal,{}};return f;};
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
    auto table_plan=plan;const LogicalSchema target{{107,"renamed",{},false}};plan_table_output(table_plan,target);
    check(table_plan.stages.back().table_output.has_value() && table_plan.stages.back().table_output->schema==target);
    check(encode_native_task_fragment(*table_plan.stages.back().native_fragment)==native_bytes);
    for(const auto &task:table_plan.stages.back().tasks){const auto spec=plan_task_spec(table_plan,table_plan.stages.back(),task,{"native-range-table",4,task.id,0},"/tmp/native-range-table");check(required_task_protocol(spec)==lemo::current_task_protocol && spec.table_output && spec.table_output->schema==target);}
    auto wrong_target = target;
    wrong_target[0].type = {LogicalTypeId::Varchar};
    const auto *original_tasks = plan.stages.back().tasks.data();
    EXPECT_THROW(plan_table_output(plan, wrong_target), std::invalid_argument);
    EXPECT_FALSE(plan.stages.back().table_output);
    EXPECT_EQ(plan.stages.back().tasks.data(), original_tasks);
    EXPECT_EQ(encode_native_task_fragment(*plan.stages.back().native_fragment), native_bytes);
    EXPECT_THROW(plan_table_output(table_plan, target), std::invalid_argument);
    ASSERT_TRUE(table_plan.stages.back().table_output);
    EXPECT_EQ(table_plan.stages.back().table_output->schema, target);
    auto bad=plan;bad.stages[3].tasks[0].inputs.pop_back();bad.stages[3].tasks[0].input_ports[0].inputs={0};rejects([&]{validate_plan(bad);});
    bad=plan;bad.stages[3].tasks[0].inputs[0].producer->partition=1;rejects([&]{validate_plan(bad);});
    bad=plan;std::swap(bad.stages[3].tasks[0],bad.stages[3].tasks[1]);rejects([&]{validate_plan(bad);});
    bad=plan;bad.stages[3].native_fragment->range->keys[0].descending=true;rejects([&]{validate_plan(bad);});
    bad=plan;bad.stages[1].native_fragment->range.reset();bad.stages[1].native_fragment->format_version=2;rejects([&]{validate_plan(bad);});
    bad=plan;auto second_bag=evaluated;second_bag.id=5;second_bag.exchanges={{5,0,ExchangeKind::Gather,1,0}};bad.stages.insert(bad.stages.begin()+1,second_bag);
    for(auto &input:bad.stages[2].tasks[0].inputs)input.producer->stage_id=5;bad.stages[2].tasks[0].input_ports[0].exchange=5;rejects([&]{validate_plan(bad);});
}

TEST(Dataset, CoalesceGroupCountsEachSelectedBucketOnceAcrossMapsAndJoinSides) {
    auto plan = test::native_join_tasks({"left-a", "left-b"}, {"right-a", "right-b"}, 3);
    auto &join = plan.stages.back();
    join.shuffle_reads = analyze_physical_shuffle_reads(plan, join).groups;
    const auto snapshot = make_plan_snapshot(std::move(plan), "coalesce-join");
    Materialization left, right;
    left.statistics.port_partitions = {{{0, 0}, {1, 10}}, {{0, 1}, {0, 0}}, {{0, 2}, {1, 20}},
        {{1, 0}, {1, UINT64_MAX}}};
    right.statistics.port_partitions = {{{0, 0}, {1, 4}}, {{0, 1}, {1, 5}}, {{0, 2}, {1, 6}}};
    std::vector<uint32_t> lookups;
    const auto groups = detail::coalesce_group_bytes(*snapshot, snapshot->plan().stages.back(),
        [&](uint32_t id) {
            lookups.push_back(id);
            return id == 0 ? &left : &right;
        });
    ASSERT_EQ(groups.size(), 1u);
    EXPECT_EQ(groups.at({0, 1}), 45u);
    EXPECT_EQ(lookups, (std::vector<uint32_t>{0, 1}));
}

TEST(Dataset, CoalesceGroupRejectsMissingMiddleBucketAndOverflowOnSparseTaskIds) {
    auto plan = test::native_shuffle_tasks({"a", "b"}, 3);
    auto &stage = plan.stages.back();
    for (auto &task : stage.tasks) {
        task.partition_id = task.id;
        task.id = 101 - 7 * task.id;
    }
    stage.shuffle_reads = analyze_physical_shuffle_reads(plan, stage).groups;
    const auto snapshot = make_plan_snapshot(std::move(plan), "coalesce-sparse");
    Materialization source;
    auto &partitions = source.statistics.port_partitions;
    partitions = {{{0, 0}, {1, UINT64_MAX}}, {{0, 2}, {0, 0}}};
    const auto measure = [&] {
        return detail::coalesce_group_bytes(*snapshot, snapshot->plan().stages.back(),
            [&](uint32_t id) {
                EXPECT_EQ(id, 0u);
                return &source;
            });
    };
    EXPECT_THROW(measure(), std::runtime_error);
    partitions[{0, 1}] = {0, 0};
    EXPECT_EQ(measure().at({0, UINT32_MAX}), UINT64_MAX);
    partitions.at({0, 2}).stored_bytes = 1;
    EXPECT_THROW(measure(), std::runtime_error);
}

void check_coalesced_input_budget(uint32_t maps, uint32_t buckets, bool accepted) {
    std::vector<std::filesystem::path> files;
    for (uint32_t map = 0; map < maps; ++map) files.emplace_back("input-" + std::to_string(map));
    auto plan = test::native_shuffle_tasks(files, buckets);
    auto &sink = plan.stages.back();
    sink.shuffle_reads = analyze_physical_shuffle_reads(plan, sink).groups;
    ASSERT_EQ(sink.shuffle_reads.size(), 1u);
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto before = proof;
    const auto base = make_plan_snapshot_from_validation(plan, "budget", proof);
    const SourceShuffleReadBoundaries request{sink.id, sink.shuffle_reads.front().id, {0, buckets}};
    std::string reason;
    const auto result = replay_source_shuffle_read_boundaries(base, {request}, proof, &reason);
    ASSERT_TRUE(same_adaptive_plan(base->plan(), plan));
    if (!accepted) {
        EXPECT_FALSE(result);
        EXPECT_EQ(reason, "source-read-input-budget");
        EXPECT_EQ(proof, before);
        return;
    }
    ASSERT_TRUE(result);
    ASSERT_TRUE(execution_plan_matches_validation(result->plan(), proof));
    const auto &tasks = result->plan().stages.back().tasks;
    ASSERT_EQ(tasks.size(), 1u);
    const auto &task = tasks.front();
    ASSERT_EQ(task.inputs.size(), 10000u);
    ASSERT_EQ(task.input_ports.size(), 1u);
    ASSERT_EQ(task.input_ports.front().inputs.size(), 10000u);
    for (uint32_t slot = 0; slot < 10000; ++slot) {
        ASSERT_EQ(task.input_ports.front().inputs[slot], slot);
        const auto &ref = task.inputs[slot].producer;
        ASSERT_TRUE(ref);
        ASSERT_EQ(ref->task_id, slot % maps);
        ASSERT_EQ(ref->partition, slot / maps);
    }
}

TEST(Dataset, CoalesceAcceptsExactlyTenThousandExplicitInputs) {
    check_coalesced_input_budget(100, 100, true);
}

TEST(Dataset, CoalesceRejectsTenThousandAndOneInputsWithoutReplacingProof) {
    check_coalesced_input_budget(73, 137, false);
}

Materialization shuffle_materialization(const ExecutionPlanSnapshot &base, size_t stage_index = 0, uint64_t bytes = 10) {
    Materialization source;
    source.generation = 1;
    std::vector<ResultManifest> manifests;
    const auto &stage = base.plan().stages.at(stage_index);
    for (const auto &task : stage.tasks) {
        const auto map = task.id;
        ResultManifest manifest{{base.query(), stage.id, map, 0}, {}};
        for (uint32_t bucket = 0; bucket < base.plan().partition_count; ++bucket)
            manifest.outputs.push_back({bucket, "/block-" + std::to_string(map) + "-" + std::to_string(bucket), 1, bytes, 0});
        source.blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));
        manifests.push_back(std::move(manifest));
    }
    source.statistics = summarize_stage(base.plan(), base.query(), base.sha256(), stage.id, manifests);
    return source;
}

class PhysicalSkew : public ::testing::Test {
protected:
    ExecutionPlan plan;
    AdaptivePhysicalPlan context;
    AdaptiveOptimizationOptions options;
    AdaptiveDecisionDiagnostic trace;
    std::shared_ptr<const ExecutionPlanSnapshot> base;
    size_t encodes = 0;

    void SetUp() override {
        namespace p = lemo::physical;
        plan = test::native_join_tasks({"a", "b"}, {"c", "d"}, 4);
        base = make_plan_snapshot(plan, "skew");
        const auto &sink = plan.stages.back();
        auto &region = context.regions[sink.id];
        region.original = *sink.native_fragment;
        region.keys = region.original.partitioning.keys;
        ASSERT_EQ(region.keys.size(), 2u);
        region.ordinary_join = true;
        auto &request = region.request.emplace();
        request.kind = p::PhysicalNodeKind::HashPartitionedJoin;
        const p::RegionRef predicate{p::SessionId(1), p::RegionId(1)};
        const p::ComparisonSemantics comparison{"contract:BIGINT", "", false, false, {}};
        const auto input = [&](uint32_t side) {
            const p::ValueId value(side + 1);
            p::InputPort port;
            port.port = region.keys[side].port;
            port.producer = {p::NodeId(side + 1), 0};
            port.domain = p::ConsumptionDomain::CoPartitioned;
            port.columns = {{value, "user_id", duckdb::LogicalType::BIGINT, true, p::ValueRole::Business, comparison}};
            port.bindings = {{0, 0, value}};
            return port;
        };
        const auto left = input(0), right = input(1);
        request.node = {p::NodeId(3), {left, right}, {{0, p::DatasetId(3), left.columns}}, {predicate}, {}};
        p::JoinSpec join;
        join.predicate = predicate;
        join.buckets = plan.partition_count;
        join.hash = {"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {duckdb::LogicalType::BIGINT}, {comparison}};
        join.keys.push_back({{left.producer, 0, left.columns.front().value},
                             {right.producer, 0, right.columns.front().value}, p::EqualityMode::Ordinary});
        request.selected_node = std::make_shared<p::HashPartitionedJoinNode>(request.node, join);
        // Exercise physical planning and plan validation only. No Worker executes this fixture.
        context.encode = [this](const p::FragmentRequest &replacement) {
            ++encodes;
            EXPECT_TRUE(replacement.partition_pairs);
            auto fragment = *plan.stages.back().native_fragment;
            fragment.partition_pairs = true;
            fragment.format_version = 27;
            return p::EncodedPhysicalFragment{fragment, {}, make_task_computation_base(fragment)};
        };
        options.broadcast = false;
        options.target_bytes = 10;
        options.skew_factor = 2;
    }

    void use_shared_reads(bool merge_first_two) {
        auto &tasks = plan.stages.back().tasks;
        if (merge_first_two) tasks.erase(tasks.begin() + 1);
        for (auto &task : tasks) {
            const auto end = merge_first_two && task.id == 0 ? 2u : task.id + 1;
            task.inputs.clear();
            for (auto &port : task.input_ports) {
                port.inputs = {static_cast<uint32_t>(task.inputs.size())};
                PlanInput input;
                input.producer = ProducerPartition{port.exchange - 1, 0, task.id, 0};
                input.shuffle = SharedShuffleRead{0, 2, end};
                task.inputs.push_back(std::move(input));
            }
        }
        base = make_plan_snapshot(plan, "shared-skew");
    }

    Materialization source(size_t side, std::array<uint64_t, 4> totals) const {
        auto result = shuffle_materialization(*base, side);
        for (auto &selected : result.blocks.producers) {
            auto manifest = std::make_shared<ResultManifest>(*selected);
            for (auto &file : manifest->outputs) {
                const auto total = totals.at(file.partition);
                file.bytes = manifest->identity.task_id ? total / 2 : total - total / 2;
                result.statistics.port_partitions.at({file.port, file.partition}).stored_bytes = total;
            }
            selected = manifest;
        }
        return result;
    }

    std::optional<AdaptiveResultPlan> candidate(const Materialization &left, const Materialization &right) {
        return replan_physical_stage(context, plan, plan.result_stage, left, right, options, nullptr, &trace);
    }

    static void expect_one_split(const ExecutionPlanSnapshot &snapshot, uint32_t split_side) {
        const auto &tasks = snapshot.plan().stages.back().tasks;
        ASSERT_EQ(tasks.size(), 5u);
        for (uint32_t map = 0; map < 2; ++map) {
            const auto &task = tasks.at(3 + map);
            ASSERT_EQ(task.inputs.size(), 2u);
            ASSERT_TRUE(task.inputs[0].shuffle && task.inputs[1].shuffle);
            EXPECT_EQ(*task.inputs[split_side].shuffle, (SharedShuffleRead{map, map + 1, 4}));
            EXPECT_EQ(*task.inputs[1 - split_side].shuffle, (SharedShuffleRead{0, 2, 4}));
        }
    }

    void TearDown() override {
        if (base) EXPECT_TRUE(same_adaptive_plan(plan, base->plan()));
    }
};

TEST_F(PhysicalSkew, ExactMedianAndTargetThresholdsKeepOriginalTasks) {
    // floor((6 + 9) / 2) * 2 = 14. The right side is bounded by the target.
    EXPECT_FALSE(candidate(source(0, {4, 6, 9, 14}), source(1, {2, 4, 4, 10})));
    ASSERT_TRUE(trace.skew_thresholds);
    EXPECT_EQ(*trace.skew_thresholds, (std::array<uint64_t, 2>{14, 10}));
    EXPECT_STREQ(trace.skew_reason, "no-splittable-bucket");
    EXPECT_EQ(trace.skew_extra_replication_bytes, 0u);
    EXPECT_EQ(encodes, 0u);
}

TEST_F(PhysicalSkew, MedianScalingSaturatesWithoutWrapping) {
    const auto large = UINT64_MAX / 4;
    options.skew_factor = 5;
    EXPECT_FALSE(candidate(source(0, {large, large, large, large}), source(1, {2, 4, 4, 10})));
    ASSERT_TRUE(trace.skew_thresholds);
    EXPECT_EQ(trace.skew_thresholds->at(0), UINT64_MAX);
    EXPECT_STREQ(trace.skew_reason, "no-splittable-bucket");
    EXPECT_EQ(encodes, 0u);
}

TEST_F(PhysicalSkew, ColdSideStillRequiresCompleteOutputs) {
    auto left = source(0, {4, 6, 9, 14});
    auto missing = std::make_shared<ResultManifest>(*left.blocks.producers.front());
    missing->outputs.pop_back();
    left.blocks.producers.front() = missing;
    try {
        (void)candidate(left, source(1, {2, 4, 4, 10}));
        FAIL() << "accepted a missing cold block";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("incomplete result ports/partitions"), std::string::npos);
    }
    EXPECT_EQ(encodes, 0u);
}

TEST_F(PhysicalSkew, ColdSharedReadAcrossBucketsKeepsIncompatibleReason) {
    use_shared_reads(true);
    EXPECT_FALSE(candidate(source(0, {4, 6, 9, 14}), source(1, {2, 4, 4, 10})));
    EXPECT_STREQ(trace.skew_reason, "incompatible-shuffle-input");
    EXPECT_FALSE(trace.skew_extra_replication_bytes);
    EXPECT_EQ(encodes, 0u);
}

TEST_F(PhysicalSkew, SharedRightSplitChargesTheUnsplitLeftBucket) {
    use_shared_reads(false);
    const auto result = candidate(source(0, {4, 6, 9, 14}), source(1, {2, 4, 4, 11}));
    ASSERT_TRUE(result && result->snapshot) << trace.skew_reason;
    EXPECT_EQ(trace.skew_extra_replication_bytes, 14u);
    EXPECT_EQ(encodes, 1u);
    expect_one_split(*result->snapshot, 1);
}

TEST_F(PhysicalSkew, OneHotSideChargesOppositeBucketAtBudgetBoundary) {
    const auto left = source(0, {4, 6, 9, 15});
    const auto right = source(1, {2, 4, 4, 10});
    options.replication_bytes = 9;
    EXPECT_FALSE(candidate(left, right));
    EXPECT_STREQ(trace.skew_reason, "replication-budget");
    EXPECT_EQ(trace.skew_extra_replication_bytes, 10u);
    EXPECT_EQ(encodes, 0u);

    options.replication_bytes = 10;
    const auto result = candidate(left, right);
    ASSERT_TRUE(result && result->snapshot) << trace.skew_reason;
    EXPECT_EQ(result->rule, AdaptiveRule::Skew);
    EXPECT_EQ(trace.skew_extra_replication_bytes, 10u);
    EXPECT_EQ(encodes, 1u);
    expect_one_split(*result->snapshot, 0);
}

TEST_F(PhysicalSkew, TwoHotSidesKeepAllPairsAndOriginalBucketCosts) {
    const auto result = candidate(source(0, {4, 6, 9, 15}), source(1, {2, 4, 4, 13}));
    ASSERT_TRUE(result && result->snapshot) << trace.skew_reason;
    EXPECT_EQ(trace.skew_extra_replication_bytes, 28u);
    EXPECT_EQ(encodes, 1u);
    const auto &tasks = result->snapshot->plan().stages.back().tasks;
    ASSERT_EQ(tasks.size(), 7u);
    for (uint32_t pair = 0; pair < 4; ++pair) {
        const auto &task = tasks.at(3 + pair);
        ASSERT_EQ(task.inputs.size(), 2u);
        for (size_t side = 0; side < 2; ++side) {
            const auto &input = task.inputs[side];
            ASSERT_TRUE(input.producer && input.shuffle);
            const auto map = side ? pair % 2 : pair / 2;
            EXPECT_EQ(input.producer->stage_id, side);
            EXPECT_EQ(input.producer->partition, 3u);
            EXPECT_EQ(*input.shuffle, (SharedShuffleRead{map, map + 1, 4}));
        }
    }
}

class SharedCoalesceEvidence : public ::testing::Test {
protected:
    ExecutionPlan plan;
    std::shared_ptr<const ExecutionPlanSnapshot> base;
    Materialization source;

    void SetUp() override {
        plan = test::native_shuffle_tasks({"a", "b"}, 3);
        auto &sink = plan.stages.back();
        for (auto &task : sink.tasks) {
            task.inputs.resize(1);
            task.input_ports.front().inputs = {0};
            task.inputs.front().shuffle = SharedShuffleRead{0, 2, task.id + 1};
        }
        sink.shuffle_reads = analyze_physical_shuffle_reads(plan, sink).groups;
        ASSERT_EQ(sink.shuffle_reads.size(), 1u);
        base = make_plan_snapshot(plan, "shared");
        source = shuffle_materialization(*base);
    }

    void expect_rejection(const Materialization &invalid, const char *message,
                          const Materialization *secondary = nullptr) {
        try {
            (void)coalesce_shuffle_reads(plan, 1, invalid, secondary, 40, nullptr, nullptr, 1, 1);
            FAIL() << "accepted invalid materialization";
        } catch (const std::runtime_error &error) {
            EXPECT_NE(std::string(error.what()).find(message), std::string::npos) << error.what();
        }
        EXPECT_TRUE(same_adaptive_plan(plan, base->plan()));
        const auto retry = coalesce_shuffle_reads(plan, 1, source, nullptr, 40, nullptr, nullptr, 1, 1);
        ASSERT_TRUE(retry);
        EXPECT_EQ(retry->task_groups, (std::vector<std::vector<uint32_t>>{{0, 1}, {2}}));
    }
};

TEST_F(SharedCoalesceEvidence, UnchangedLayoutStillValidatesSourceBeforeRetry) {
    AdaptivePlanState state(base);
    const auto proof = state.validated_plan();
    const auto &installed = proof.snapshot()->plan();
    std::string reason;
    // Each reducer owns 20 bytes. No pair fits in a 20-byte target.
    EXPECT_FALSE(coalesce_shuffle_reads(installed, 1, source, nullptr, 20, &reason, &proof, 1, 1));
    EXPECT_EQ(reason, "no-reduction-or-missing-compatible-source");
    auto stale = source;
    stale.generation = 0;
    EXPECT_THROW(coalesce_shuffle_reads(installed, 1, stale, nullptr, 20, &reason, &proof, 1, 1),
        std::runtime_error);
    const auto retry = coalesce_shuffle_reads(installed, 1, source, nullptr, 40, &reason, &proof, 1, 1);
    ASSERT_TRUE(retry && retry->snapshot);
    EXPECT_EQ(retry->task_groups, (std::vector<std::vector<uint32_t>>{{0, 1}, {2}}));
    EXPECT_EQ(state.validated_plan().snapshot(), base);
    EXPECT_TRUE(same_adaptive_plan(installed, plan));
}

TEST_F(SharedCoalesceEvidence, DuplicateBlockRetainsItsDiagnostic) {
    auto invalid = source;
    auto manifest = std::make_shared<ResultManifest>(*invalid.blocks.producers.back());
    manifest->outputs[2].partition = 1;
    invalid.blocks.producers.back() = manifest;
    expect_rejection(invalid, "duplicate adaptive block");
}

TEST_F(SharedCoalesceEvidence, ForeignBlockRetainsItsDiagnostic) {
    auto invalid = source;
    auto manifest = std::make_shared<ResultManifest>(*invalid.blocks.producers.back());
    manifest->identity.stage_id = 1;
    invalid.blocks.producers.back() = manifest;
    expect_rejection(invalid, "foreign adaptive block");
}

TEST_F(SharedCoalesceEvidence, MissingBlockNeedsEmptyBucketProof) {
    auto invalid = source;
    auto manifest = std::make_shared<ResultManifest>(*invalid.blocks.producers.back());
    manifest->outputs.pop_back();
    invalid.blocks.producers.back() = manifest;
    expect_rejection(invalid, "incomplete result ports/partitions");
}

TEST_F(SharedCoalesceEvidence, StaleBucketTotalsCannotDriveCoalescing) {
    auto invalid = source;
    ++invalid.statistics.port_partitions.at({0, 1}).stored_bytes;
    expect_rejection(invalid, "adaptive statistics differ from complete selected blocks");
}

TEST_F(SharedCoalesceEvidence, DuplicateSourceCannotReplacePrimary) {
    expect_rejection(source, "duplicate/foreign adaptive source", &source);
}

TEST_F(SharedCoalesceEvidence, UnknownStageRetainsSourceDiagnostic) {
    auto invalid = source;
    invalid.statistics.stage_id = 99;
    expect_rejection(invalid, "duplicate/foreign adaptive source");
}

TEST(Dataset, ByteCoalesceIsolatesExplicitBytesAtIdenticalJoinCoordinates) {
    auto plan = test::native_join_tasks({"a"}, {"b"}, 3);
    auto &sink = plan.stages.back();
    sink.shuffle_reads = analyze_physical_shuffle_reads(plan, sink).groups;
    ASSERT_EQ(sink.shuffle_reads.size(), 1u);
    const auto base = make_plan_snapshot(plan, "paired");
    const auto left = shuffle_materialization(*base, 0, 10);
    const auto right = shuffle_materialization(*base, 1, 30);
    const auto result = coalesce_shuffle_reads(plan, 2, left, &right, 80, nullptr, nullptr, 1, 1);
    ASSERT_TRUE(result);
    // Each bucket costs 40. Using either side twice would fit all three or only one.
    EXPECT_EQ(result->task_groups, (std::vector<std::vector<uint32_t>>{{0, 1}, {2}}));
    EXPECT_TRUE(same_adaptive_plan(plan, base->plan()));
}

TEST(Dataset, ByteCoalesceCountsSharedAndExplicitJoinSidesSeparately) {
    auto plan = test::native_join_tasks({"a", "b"}, {"c"}, 3);
    auto &sink = plan.stages.back();
    for (auto &task : sink.tasks) {
        // The left port covers both maps in one read. The right keeps its
        // explicit block, including the same task, port and bucket coordinates.
        ASSERT_EQ(task.inputs.size(), 3u);
        ASSERT_EQ(task.inputs.at(0).producer.value().stage_id, 0u);
        ASSERT_EQ(task.inputs.at(2).producer.value().stage_id, 1u);
        task.inputs.erase(task.inputs.begin() + 1);
        for (auto &port : task.input_ports) {
            if (port.exchange == 1) port.inputs = {0};
            else port.inputs = {1};
        }
        task.inputs[0].shuffle = SharedShuffleRead{0, 2, task.id + 1};
    }
    sink.shuffle_reads = analyze_physical_shuffle_reads(plan, sink).groups;
    ASSERT_EQ(sink.shuffle_reads.size(), 1u);
    const auto base = make_plan_snapshot(plan, "mixed");
    const auto left = shuffle_materialization(*base);
    const auto right = shuffle_materialization(*base, 1);
    const auto result = coalesce_shuffle_reads(plan, 2, left, &right, 60, nullptr, nullptr, 1, 1);
    ASSERT_TRUE(result);
    // 20 + 10 bytes per bucket, so only the first two fit together.
    EXPECT_EQ(result->task_groups, (std::vector<std::vector<uint32_t>>{{0, 1}, {2}}));
    EXPECT_TRUE(same_adaptive_plan(plan, base->plan()));
}

static void register_sparse_outputs(OutputTracker &tracker, const ExecutionPlan &plan,
                                    const std::string &query, bool all_empty) {
    const auto &stage = plan.stages.front();
    for (const auto &task : stage.tasks) {
        ResultManifest manifest;
        manifest.identity = {query, stage.id, task.id, 0};
        std::vector<std::string> hashes;
        for (uint32_t bucket = 0; bucket < 3; ++bucket) {
            const auto key = remote_task_key(manifest.identity) + output_suffix(0, bucket);
            const bool empty = all_empty || bucket == 1;
            auto &file = manifest.outputs.emplace_back();
            file.partition = bucket;
            file.path = std::filesystem::path("/objects") / key;
            file.rows = empty ? 0 : 1;
            file.bytes = empty ? 0 : 10;
            hashes.push_back(empty ? empty_sha256() : std::string(64, 'b'));
        }
        auto spec = plan_task_spec(plan, stage, task, manifest.identity, "/producer");
        spec.sparse_shuffle = true;
        const SchedulingWorker worker{{"127.0.0.1", 9001}, "worker-a", "registration-a", 2};
        tracker.register_selected(OutputTracker::prepare_selected(spec, manifest, worker, hashes));
    }
}

TEST(Dataset, FullyEmptyShuffleHasKnownZeroStatisticsWithoutPayloads) {
    const auto plan = test::native_shuffle_tasks({"a", "b"}, 3);
    const auto base = make_plan_snapshot(plan, "empty");
    OutputTracker tracker(plan, base->query(), base->sha256());
    register_sparse_outputs(tracker, plan, base->query(), true);
    EXPECT_FALSE(tracker.statistics({0, 0}));
    const auto *current = tracker.complete(0);
    ASSERT_NE(current, nullptr);
    ASSERT_EQ(current->blocks.size(), 0u);
    const auto stage = tracker.statistics({0, 0});
    ASSERT_TRUE(stage);
    EXPECT_EQ(stage->selected_tasks, 2u);
    EXPECT_EQ(stage->partitions, 3u);
    EXPECT_EQ(stage->summary.rows, 0u);
    EXPECT_EQ(stage->summary.stored_bytes, 0u);
    for (uint32_t task = 0; task < 2; ++task) {
        const TaskIdentity id{"empty", 0, task, 0};
        const auto output = tracker.statistics({0, 0, {}, id});
        ASSERT_TRUE(output);
        EXPECT_EQ(output->partitions, 3u);
        EXPECT_EQ(output->summary.rows, 0u);
        EXPECT_EQ(output->summary.stored_bytes, 0u);
        EXPECT_FALSE(tracker.statistics({0, 1, {}, id}));
    }
    ASSERT_TRUE(tracker.invalidate({"empty", 0, 0, 0}));
    EXPECT_FALSE(tracker.statistics({0, 0}));
}

TEST(Dataset, ByteCoalesceCountsCompactEmptyBucketsInPartialMapReads) {
    auto plan = test::native_shuffle_tasks({"a", "b"}, 3);
    auto &sink = plan.stages.back();
    for (auto &task : sink.tasks) {
        for (uint32_t map = 0; map < 2; ++map)
            task.inputs[map].shuffle = SharedShuffleRead{map, map + 1, task.id + 1};
    }
    sink.shuffle_reads = analyze_physical_shuffle_reads(plan, sink).groups;
    ASSERT_EQ(sink.shuffle_reads.size(), 1u);
    const auto base = make_plan_snapshot(plan, "partial");
    OutputTracker tracker(plan, base->query(), base->sha256());
    const auto &stage = plan.stages.front();
    register_sparse_outputs(tracker, plan, base->query(), false);
    const auto *source = tracker.complete(0);
    ASSERT_NE(source, nullptr);
    ASSERT_EQ(source->blocks.size(), 4u);
    ASSERT_TRUE(source->blocks.is_empty(0, 0, 1));
    ASSERT_TRUE(source->blocks.is_empty(1, 0, 1));
    const auto id = source->statistics.selected.front();
    const auto empty = tracker.statistics({stage.id, 0, 1, id});
    ASSERT_TRUE(empty);
    EXPECT_EQ(empty->summary.rows, 0u);
    EXPECT_EQ(empty->summary.stored_bytes, 0u);
    const auto task_summary = tracker.statistics({stage.id, 0, {}, id});
    ASSERT_TRUE(task_summary);
    EXPECT_EQ(task_summary->partitions, 3u);
    EXPECT_EQ(task_summary->summary.rows, 2u);
    EXPECT_EQ(task_summary->summary.stored_bytes, 20u);
    EXPECT_FALSE(tracker.statistics({stage.id, 0, 3, id}));
    const auto result = coalesce_shuffle_reads(plan, 1, *source, nullptr, 20, nullptr, nullptr, 1, 1);
    ASSERT_TRUE(result);
    // The middle bucket takes no bytes but keeps its original position.
    EXPECT_EQ(result->task_groups, (std::vector<std::vector<uint32_t>>{{0, 1}, {2}}));
    EXPECT_TRUE(same_adaptive_plan(plan, base->plan()));
}

TEST(Dataset, CoalesceBoundariesCoverBothSparseJoinProducersPerBucket) {
    auto plan = test::native_join_tasks({"left-a", "left-b"}, {"right"}, 3);
    plan.stages[0].tasks[0].id = 71;
    plan.stages[0].tasks[1].id = 5;
    plan.stages[1].tasks[0].id = 29;
    auto &join = plan.stages.back();
    for (auto &task : join.tasks) for (auto &input : task.inputs) {
        auto &ref = *input.producer;
        ref.task_id = plan.stages.at(ref.stage_id).tasks.at(ref.task_id).id;
    }
    join.shuffle_reads = analyze_physical_shuffle_reads(plan, join).groups;
    ASSERT_EQ(join.shuffle_reads.size(), 1u);
    const auto base = make_plan_snapshot(plan, "sparse-join");
    const auto left = shuffle_materialization(*base);
    const auto right = shuffle_materialization(*base, 1);
    const auto result = coalesce_shuffle_reads_to_boundaries(base, 2, left, {0, 2, 3}, {}, &right);
    ASSERT_TRUE(result && result->snapshot);
    const auto &tasks = result->snapshot->plan().stages.back().tasks;
    ASSERT_EQ(tasks.size(), 2u);
    using Block = std::tuple<uint32_t, uint32_t, uint32_t>;
    const std::vector<std::vector<Block>> expected{
        {{0, 5, 0}, {0, 5, 1}, {0, 71, 0}, {0, 71, 1}, {1, 29, 0}, {1, 29, 1}},
        {{0, 5, 2}, {0, 71, 2}, {1, 29, 2}}};
    for (size_t i = 0; i < tasks.size(); ++i) {
        std::vector<Block> blocks;
        for (const auto &input : tasks[i].inputs) {
            ASSERT_TRUE(input.producer && !input.shuffle);
            const auto &ref = *input.producer;
            blocks.emplace_back(ref.stage_id, ref.task_id, ref.partition);
        }
        std::sort(blocks.begin(), blocks.end());
        EXPECT_EQ(blocks, expected[i]);
    }
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
}

enum class ConsumerRead { Explicit, Shared, Partial };

void check_coalesced_consumer(ConsumerRead mode) {
    auto plan = test::native_shuffle_tasks({"a", "b"}, 2);
    auto consumer = plan.stages.back();
    auto &middle = plan.stages.back();
    middle.exchanges = {{2, 0, ExchangeKind::Hash, 2, 1}};
    for (auto &task : middle.tasks) task.output_ports = {{0, OutputLayout::Hash, 2, 0, 1}};
    middle.shuffle_reads = analyze_physical_shuffle_reads(plan, middle).groups;
    ASSERT_EQ(middle.shuffle_reads.size(), 1u);
    const SourceShuffleReadBoundaries request{middle.id, middle.shuffle_reads.front().id, {0, 2}};
    consumer.id = 2;
    for (auto &task : consumer.tasks) {
        auto &port = task.input_ports.front();
        port.exchange = 2;
        for (auto &input : task.inputs) input.producer->stage_id = 1;
        // A later partial input must still reject a candidate after the first full read.
        if (mode == ConsumerRead::Shared || (mode == ConsumerRead::Partial && task.id == 0)) {
            task.inputs.resize(1);
            port.inputs = {0};
            task.inputs[0].shuffle = SharedShuffleRead{0, 2, task.id + 1};
        } else if (mode == ConsumerRead::Partial) {
            for (uint32_t map = 0; map < 2; ++map)
                task.inputs[map].shuffle = SharedShuffleRead{map, map + 1, task.id + 1};
        }
    }
    plan.result_stage = consumer.id;
    plan.stages.push_back(std::move(consumer));
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto before = proof;
    const auto base = make_plan_snapshot_from_validation(plan, "rebind", proof);
    const auto source = shuffle_materialization(*base);
    std::string native_reason, replay_reason;
    const auto native = coalesce_shuffle_reads(base->plan(), 1, source, nullptr, 1024, &native_reason);
    const auto replay = replay_source_shuffle_read_boundaries(base, {request}, proof, &replay_reason);
    ASSERT_TRUE(same_adaptive_plan(base->plan(), plan));
    if (mode == ConsumerRead::Partial) {
        EXPECT_FALSE(native);
        EXPECT_EQ(native_reason, "unproved-shared-map-subdomain-rebinding");
        EXPECT_FALSE(coalesce_shuffle_reads_to_boundaries(base, 1, source, {0, 2}));
        EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
        EXPECT_FALSE(replay);
        EXPECT_EQ(replay_reason, "source-replay-needs-partial-map-consumer-lowering");
        EXPECT_EQ(proof, before);
        return;
    }
    ASSERT_TRUE(native) << native_reason;
    ASSERT_TRUE(replay) << replay_reason;
    EXPECT_TRUE(execution_plan_matches_validation(replay->plan(), proof));
    for (const auto *candidate : {&native->plan, &replay->plan()}) {
        ASSERT_EQ(candidate->stages.at(1).tasks.size(), 1u);
        const auto &tasks = candidate->stages.at(2).tasks;
        ASSERT_EQ(tasks.size(), 2u);
        for (uint32_t bucket = 0; bucket < 2; ++bucket) {
            const auto &task = tasks[bucket];
            ASSERT_EQ(task.inputs.size(), 1u);
            ASSERT_EQ(task.input_ports.size(), 1u);
            EXPECT_EQ(task.input_ports[0].inputs, std::vector<uint32_t>{0});
            const auto &input = task.inputs.front();
            ASSERT_TRUE(input.producer);
            EXPECT_EQ(input.producer->stage_id, 1u);
            EXPECT_EQ(input.producer->task_id, 0u);
            EXPECT_EQ(input.producer->partition, bucket);
            if (mode == ConsumerRead::Shared) {
                ASSERT_TRUE(input.shuffle);
                EXPECT_EQ(*input.shuffle, (SharedShuffleRead{0, 1, bucket + 1}));
            } else EXPECT_FALSE(input.shuffle);
        }
    }
}

TEST(Dataset, CoalesceDeduplicatesReboundExplicitMapsPerReducer) {
    check_coalesced_consumer(ConsumerRead::Explicit);
}

TEST(Dataset, CoalesceRebindsCompleteSharedMapRanges) {
    check_coalesced_consumer(ConsumerRead::Shared);
}

TEST(Dataset, CoalesceRefusesPartialMapRangesWithoutChangingTheBase) {
    check_coalesced_consumer(ConsumerRead::Partial);
}

ExecutionPlan sparse_map_plan(bool declared) {
    auto plan = test::native_shuffle_tasks({"a", "b"}, 3);
    auto consumer = plan.stages.back();
    auto &middle = plan.stages.back();
    middle.exchanges = {{2, 0, ExchangeKind::Hash, 3, 1}};
    const uint32_t ids[] = {71, 5, 29};
    for (auto &task : middle.tasks) {
        task.id = ids[task.id];
        task.output_ports = {{0, OutputLayout::Hash, 3, 0, 1}};
    }
    middle.shuffle_reads = analyze_physical_shuffle_reads(plan, middle).groups;
    consumer.id = 2;
    for (auto &task : consumer.tasks) {
        task.inputs = {{{}, ProducerPartition{1, 5, task.id, 0}}};
        task.inputs[0].shuffle = SharedShuffleRead{0, 3, task.id + 1};
        task.input_ports.front().inputs = {0};
        task.input_ports.front().exchange = 2;
    }
    plan.result_stage = consumer.id;
    plan.stages.push_back(std::move(consumer));
    if (declared) plan.stages.back().shuffle_reads = analyze_physical_shuffle_reads(plan, plan.stages.back()).groups;
    return plan;
}

void expect_sparse_shared_reads(const ExecutionPlan &candidate) {
    const auto &maps = candidate.stages.at(1).tasks;
    ASSERT_EQ(maps.size(), 2u);
    EXPECT_EQ(maps[0].id, 71u);
    EXPECT_EQ(maps[1].id, 29u);
    const auto &tasks = candidate.stages.at(2).tasks;
    ASSERT_EQ(tasks.size(), 3u);
    for (uint32_t bucket = 0; bucket < 3; ++bucket) {
        ASSERT_EQ(tasks[bucket].inputs.size(), 1u);
        const auto &input = tasks[bucket].inputs.front();
        ASSERT_TRUE(input.producer && input.shuffle);
        EXPECT_EQ(input.producer->stage_id, 1u);
        EXPECT_EQ(input.producer->task_id, 29u);
        EXPECT_EQ(input.producer->partition, bucket);
        EXPECT_EQ(*input.shuffle, (SharedShuffleRead{0, 2, bucket + 1}));
    }
}

TEST(Dataset, ReplayUnchangedReadGroupsRetainsSnapshotAndValidation) {
    const auto plan = sparse_map_plan(false);
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto original = proof;
    const auto base = make_plan_snapshot_from_validation(plan, "unchanged", proof);
    ASSERT_TRUE(base->plan().stages.back().shuffle_reads.empty());
    const SourceShuffleReadBoundaries same{2, 1, {0, 1, 2, 3}};
    std::string reason;
    EXPECT_EQ(replay_source_shuffle_read_boundaries(base, {same}, proof, &reason), base);
    EXPECT_EQ(reason, "source-read-layout-unchanged");
    EXPECT_FALSE(replay_source_shuffle_read_boundaries(base, {same, same}, proof, &reason));
    EXPECT_EQ(reason, "duplicate-source-read-group");
    EXPECT_FALSE(replay_source_shuffle_read_boundaries(base, {same, {9, 1, {0, 3}}}, proof, &reason));
    EXPECT_EQ(reason, "source-replay-has-a-foreign-Stage");
    EXPECT_FALSE(replay_source_shuffle_read_boundaries(base, {{2, 9, {0, 3}}}, proof, &reason));
    EXPECT_EQ(reason, "uncertified-source-read-group");
    EXPECT_EQ(proof, original);
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
}

TEST(Dataset, ReplayCarriesSurvivingTaskIdsAcrossTwoNarrowConsumers) {
    auto plan = test::native_shuffle_tasks({"a", "b"}, 3);
    // Preserve sparse child IDs, independent of the parent's IDs and
    // storage order. The first child is also a parent for the second.
    for (uint32_t stage : {2u, 3u}) {
        const auto &parent = plan.stages.back();
        PlanStage child;
        child.id = stage;
        child.native_fragment = parent.native_fragment;
        for (const auto &upstream : parent.tasks) {
            PlanTask task;
            task.id = 10 * stage + upstream.id;
            task.inputs = {{{}, ProducerPartition{parent.id, upstream.id, 0, 0}}};
            task.input_ports = {{child.native_fragment->sources.front().port, {0}, PartitionReadKind::Narrow, 0}};
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            child.tasks.push_back(std::move(task));
        }
        std::reverse(child.tasks.begin(), child.tasks.end());
        plan.stages.push_back(std::move(child));
        plan.result_stage = stage;
    }
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto base = make_plan_snapshot_from_validation(plan, "narrow-chain", proof);
    std::string reason;
    const auto replay = replay_source_shuffle_read_boundaries(base, {{1, 1, {0, 2, 3}}}, proof, &reason);
    ASSERT_TRUE(replay) << reason;
    EXPECT_TRUE(execution_plan_matches_validation(replay->plan(), proof));
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
    const auto &first = replay->plan().stages.at(2).tasks;
    const auto &second = replay->plan().stages.at(3).tasks;
    ASSERT_EQ(first.size(), 2u);
    ASSERT_EQ(second.size(), 2u);
    for (uint32_t i = 0; i < 2; ++i) {
        const auto &middle = first[1 - i];
        const auto &result = second[i];
        EXPECT_EQ(middle.id, 20u + 2 * i);
        EXPECT_EQ(result.id, 50u + 2 * i);
        ASSERT_TRUE(middle.inputs.at(0).producer && result.inputs.at(0).producer);
        EXPECT_EQ(middle.inputs.at(0).producer->task_id, 2 * i);
        EXPECT_EQ(result.inputs.at(0).producer->task_id, middle.id);
    }
}

TEST(Dataset, ReplayConsumerUsesTheReboundSparseMapDomain) {
    const auto plan = sparse_map_plan(false);
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto original = proof;
    const auto base = make_plan_snapshot_from_validation(plan, "rebound", proof);
    const SourceShuffleReadBoundaries maps{1, 1, {0, 2, 3}};
    std::string reason;
    // The first Stage has changed by the time the invalid second request is seen.
    EXPECT_FALSE(replay_source_shuffle_read_boundaries(base, {maps, {2, 1, {0, 2}}}, proof, &reason));
    EXPECT_EQ(reason, "source-boundaries-do-not-cover-original-reducers");
    EXPECT_EQ(proof, original);
    // Submit consumer first. Topology still dictates the replay order.
    const auto replay = replay_source_shuffle_read_boundaries(base, {{2, 1, {0, 1, 3}}, maps}, proof, &reason);
    ASSERT_TRUE(replay) << reason;
    EXPECT_TRUE(execution_plan_matches_validation(replay->plan(), proof));
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
    ASSERT_EQ(replay->plan().stages.at(1).tasks.size(), 2u);
    const auto &tasks = replay->plan().stages.at(2).tasks;
    ASSERT_EQ(tasks.size(), 2u);
    for (uint32_t i = 0; i < 2; ++i) {
        ASSERT_EQ(tasks[i].inputs.size(), 1u);
        const auto &input = tasks[i].inputs.front();
        ASSERT_TRUE(input.producer && input.shuffle);
        EXPECT_EQ(input.producer->stage_id, 1u);
        EXPECT_EQ(input.producer->task_id, 29u);
        EXPECT_EQ(input.producer->partition, i);
        EXPECT_EQ(*input.shuffle, (SharedShuffleRead{0, 2, i == 0 ? 1u : 3u}));
    }
}

void check_sparse_map_rebinding(bool declared) {
    const auto plan = sparse_map_plan(declared);
    ASSERT_EQ(plan.stages.back().shuffle_reads.size(), declared ? 1u : 0u);
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto base = make_plan_snapshot_from_validation(plan, "sparse", proof);
    const auto lowered = coalesce_shuffle_reads_to_boundaries(base, 1, shuffle_materialization(*base), {0, 2, 3});
    ASSERT_TRUE(lowered && lowered->snapshot);
    std::string reason;
    const auto replay = replay_source_shuffle_read_boundaries(base, {{1, 1, {0, 2, 3}}}, proof, &reason);
    ASSERT_TRUE(replay) << reason;
    EXPECT_TRUE(execution_plan_matches_validation(replay->plan(), proof));
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
    expect_sparse_shared_reads(lowered->snapshot->plan());
    expect_sparse_shared_reads(replay->plan());
}

TEST(Dataset, CoalesceReanchorsSparseMapsForDeclaredConsumer) {
    check_sparse_map_rebinding(true);
}

TEST(Dataset, CoalesceReanchorsSparseMapsForInferredConsumer) {
    check_sparse_map_rebinding(false);
}

// Two 10-byte blocks per bucket. Merging buckets 0 and 1 removes Task 5.
// Its explicit blocks move to 71, but the first surviving Map ID is 29.
AdaptiveOptimizationOptions sparse_map_options() {
    AdaptiveOptimizationOptions options;
    options.target_bytes = 40;
    options.coalesce_min_bytes = 1;
    return options;
}

TEST(Dataset, ByteCoalesceReanchorsSparseMapsInValuePlan) {
    const auto plan = sparse_map_plan(false);
    const auto base = make_plan_snapshot(plan, "sparse");
    const auto result = select_adaptive_plan(plan, 1, shuffle_materialization(*base), nullptr, sparse_map_options());
    ASSERT_TRUE(result);
    EXPECT_EQ(result->task_groups, (std::vector<std::vector<uint32_t>>{{71, 5}, {29}}));
    expect_sparse_shared_reads(result->plan);
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
}

TEST(Dataset, ByteCoalesceReanchorsSparseMapsInValidatedSnapshot) {
    const auto plan = sparse_map_plan(true);
    AdaptivePlanState state(plan, "sparse");
    const auto proof = state.validated_plan();
    const auto &base = *proof.snapshot();
    const auto result = select_adaptive_plan(base.plan(), 1, shuffle_materialization(base), nullptr,
                                             sparse_map_options(), nullptr, &proof);
    ASSERT_TRUE(result && result->snapshot);
    EXPECT_EQ(result->task_groups, (std::vector<std::vector<uint32_t>>{{71, 5}, {29}}));
    expect_sparse_shared_reads(result->snapshot->plan());
    EXPECT_TRUE(same_adaptive_plan(base.plan(), plan));
    EXPECT_EQ(state.validated_plan().snapshot(), proof.snapshot());
}

TEST(Dataset, ByteCoalesceMapsExplicitBlocksToTheirOwnSurvivors) {
    auto plan = sparse_map_plan(false);
    for (auto &task : plan.stages.back().tasks) {
        task.inputs.clear();
        for (uint32_t map : {5u, 29u, 71u}) task.inputs.push_back({{}, ProducerPartition{1, map, task.id, 0}});
        task.input_ports.front().inputs = {0, 1, 2};
    }
    const auto base = make_plan_snapshot(plan, "sparse");
    const auto result = select_adaptive_plan(plan, 1, shuffle_materialization(*base), nullptr, sparse_map_options());
    ASSERT_TRUE(result);
    const auto &tasks = result->plan.stages.at(2).tasks;
    ASSERT_EQ(tasks.size(), 3u);
    for (const auto &task : tasks) {
        ASSERT_EQ(task.inputs.size(), 2u);
        EXPECT_EQ(task.input_ports.at(0).inputs, (std::vector<uint32_t>{0, 1}));
        for (const auto &input : task.inputs) {
            ASSERT_TRUE(input.producer);
            EXPECT_FALSE(input.shuffle);
            EXPECT_EQ(input.producer->partition, task.id);
        }
        EXPECT_EQ(task.inputs[0].producer->task_id, 71u);
        EXPECT_EQ(task.inputs[1].producer->task_id, 29u);
    }
}

ExecutionPlan zero_map_probe_with_broadcast() {
    auto plan = test::native_shuffle_tasks({"a", "b"}, 2);
    plan.stages.front().tasks.clear();
    // Keep the zero-map producer reachable through the broadcast build.
    auto &build = plan.stages.back();
    build.exchanges = {{2, 0, ExchangeKind::Broadcast, 1, 0}};
    for (auto &task : build.tasks) {
        task.inputs.resize(1);
        task.inputs[0].shuffle = SharedShuffleRead{0, 0, task.id + 1};
        task.input_ports.front().inputs = {0};
    }
    duckdb::DuckDB db(nullptr);
    duckdb::Connection owner(db);
    const auto storage_schema = scalar_storage_schema(raw_schema());
    const std::vector<NativeTaskSource> sources{{1, "probe", storage_schema}, {2, "build", storage_schema}};
    for (const auto &source : sources) register_native_fragment_source(owner, native_source_definition(source));
    auto statements = owner.ExtractStatements("SELECT a.user_id, a.amount FROM lemo_fragment_input_1() a "
                                              "JOIN lemo_fragment_input_2() b ON a.user_id=b.user_id");
    auto graph = test::bind_fragment(owner, std::move(statements.at(0)));
    const auto native = serialize_native_map_fragment(owner, graph, 1, {2});
    auto output = native_intermediate_schema(graph.types);
    for (size_t i = 0; i < output.size(); ++i) output[i].name = native.names[i];
    PlanStage sink;
    sink.id = 2;
    sink.native_fragment = native_task_fragment(native, sources, std::move(output));
    for (uint32_t bucket = 0; bucket < 2; ++bucket) {
        PlanTask task;
        task.id = bucket;
        task.inputs = {{{}, ProducerPartition{1, 0, 0, 0}}, {{}, ProducerPartition{0, 0, bucket, 0}},
                       {{}, ProducerPartition{1, 1, 0, 0}}};
        task.inputs[1].shuffle = SharedShuffleRead{0, 0, bucket + 1};
        task.input_ports = {{1, {1}, PartitionReadKind::Shuffle, 1}, {2, {0, 2}, PartitionReadKind::Broadcast, 2}};
        task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        sink.tasks.push_back(std::move(task));
    }
    plan.result_stage = sink.id;
    plan.stages.push_back(std::move(sink));
    return plan;
}

TEST(Dataset, ZeroMapStatisticsRequireCompletedExchangeAndNeverInventBuckets) {
    const auto plan = zero_map_probe_with_broadcast();
    const auto base = make_plan_snapshot(plan, "no-maps");
    OutputTracker tracker(base, base->query(), base->sha256());
    EXPECT_FALSE(tracker.statistics({0, 0}));
    const auto *current = tracker.complete(0);
    ASSERT_NE(current, nullptr);
    ASSERT_TRUE(current->statistics.selected.empty());
    ASSERT_TRUE(current->statistics.port_partitions.empty());
    const auto stats = tracker.statistics({0, 0});
    ASSERT_TRUE(stats);
    EXPECT_EQ(stats->generation, current->generation);
    EXPECT_EQ(stats->selected_tasks, 0u);
    EXPECT_EQ(stats->partitions, 0u);
    EXPECT_EQ(stats->summary.rows, 0u);
    EXPECT_EQ(stats->summary.stored_bytes, 0u);
    EXPECT_FALSE(tracker.statistics({0, 1}));
    EXPECT_FALSE(tracker.statistics({0, 0, 0}));
    EXPECT_FALSE(tracker.statistics({0, 0, {}, TaskIdentity{"no-maps", 0, 0, 0}}));
    tracker.release();
    EXPECT_FALSE(tracker.statistics({0, 0}));
}

TEST(Dataset, EmptyMapDomainReplayResetsSharedBroadcastAnchor) {
    auto plan = zero_map_probe_with_broadcast();
    for (auto &task : plan.stages.at(1).tasks) task.id += 7;
    for (auto &task : plan.stages.at(2).tasks) {
        task.inputs.resize(2);
        task.inputs[0].producer->task_id = 7;
        task.inputs[0].shuffle = SharedShuffleRead{0, 2, 1};
        task.input_ports[1].inputs = {0};
    }
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto base = make_plan_snapshot_from_validation(plan, "zero-maps", proof);
    std::string reason;
    const auto replay = replay_source_shuffle_read_boundaries(base, {{1, 1, {}}}, proof, &reason);
    ASSERT_TRUE(replay) << reason;
    EXPECT_TRUE(execution_plan_matches_validation(replay->plan(), proof));
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
    EXPECT_TRUE(replay->plan().stages.at(1).tasks.empty());
    const auto &tasks = replay->plan().stages.at(2).tasks;
    ASSERT_EQ(tasks.size(), 2u);
    for (const auto &task : tasks) {
        const auto &port = task.input_ports.at(1);
        ASSERT_EQ(port.kind, PartitionReadKind::Broadcast);
        ASSERT_EQ(port.inputs.size(), 1u);
        const auto &input = task.inputs.at(port.inputs.front());
        ASSERT_TRUE(input.producer && input.shuffle);
        EXPECT_EQ(input.producer->stage_id, 1u);
        EXPECT_EQ(input.producer->task_id, 0u);
        EXPECT_EQ(*input.shuffle, (SharedShuffleRead{0, 0, 1}));
    }
}

TEST(Dataset, EmptyShuffleReplayPreservesBroadcastSlots) {
    const auto plan = zero_map_probe_with_broadcast();
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan, {}, proof, reuse);
    const auto base = make_plan_snapshot_from_validation(plan, "empty", proof);
    std::string reason;
    const auto replay = replay_source_shuffle_read_boundaries(base, {{2, 1, {0, 0}}}, proof, &reason);
    ASSERT_TRUE(replay) << reason;
    EXPECT_TRUE(execution_plan_matches_validation(replay->plan(), proof));
    EXPECT_TRUE(same_adaptive_plan(base->plan(), plan));
    const auto &tasks = replay->plan().stages.at(2).tasks;
    ASSERT_EQ(tasks.size(), 1u);
    const auto &task = tasks.front();
    ASSERT_EQ(task.inputs.size(), 3u);
    ASSERT_EQ(task.input_ports.size(), 2u);
    const auto &probe = task.input_ports[0];
    EXPECT_EQ(probe.kind, PartitionReadKind::Source);
    EXPECT_EQ(probe.exchange, 0u);
    EXPECT_FALSE(probe.read_group);
    EXPECT_EQ(probe.inputs, std::vector<uint32_t>{0});
    EXPECT_TRUE(task.inputs[0].empty);
    EXPECT_FALSE(task.inputs[0].producer || task.inputs[0].shuffle);
    const auto &retained = task.input_ports[1];
    EXPECT_EQ(retained.kind, PartitionReadKind::Broadcast);
    EXPECT_EQ(retained.exchange, 2u);
    EXPECT_EQ(retained.inputs, (std::vector<uint32_t>{1, 2}));
    for (uint32_t map = 0; map < 2; ++map) {
        const auto &input = task.inputs[map + 1];
        ASSERT_TRUE(input.producer);
        EXPECT_EQ(input.producer->stage_id, 1u);
        EXPECT_EQ(input.producer->task_id, map);
        EXPECT_EQ(input.producer->partition, 0u);
    }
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

TEST(Dataset, CoalesceEmptyDomainsAndExactTargetsHaveFixedBoundaries) {
    EXPECT_TRUE(coalesce_group_parallelism({}, 3).empty());
    EXPECT_TRUE(coalesce_shuffle_targets({}, 5, 1, 3).empty());
    EXPECT_TRUE(coalesce_shuffle_boundaries({}, 5, 1).empty());
    EXPECT_EQ(coalesce_shuffle_boundaries({0}, 5, 0), (std::vector<uint32_t>{0, 1}));
    EXPECT_EQ(coalesce_shuffle_boundaries({5}, 5, 5), (std::vector<uint32_t>{0, 1}));
    EXPECT_EQ(coalesce_shuffle_boundaries({2, 3, 5}, 5, 0), (std::vector<uint32_t>{0, 2, 3}));
}

TEST(Dataset, CoalesceInvalidPoliciesRejectBeforeEmptyDomainShortCircuit) {
    EXPECT_THROW(coalesce_group_parallelism({}, 0), std::runtime_error);
    EXPECT_THROW(coalesce_shuffle_targets({}, 0, 1, 1), std::runtime_error);
    EXPECT_THROW(coalesce_shuffle_targets({}, 1, 0, 1), std::runtime_error);
    EXPECT_THROW(coalesce_shuffle_targets({}, 1, 1, 0), std::runtime_error);
    EXPECT_THROW(coalesce_shuffle_boundaries({}, 0, 0), std::runtime_error);
    EXPECT_THROW(coalesce_shuffle_boundaries({}, 4, 5), std::runtime_error);
    EXPECT_THROW(coalesce_shuffle_boundaries({1}, 4, 5), std::runtime_error);
    EXPECT_EQ(coalesce_shuffle_boundaries({1}, 4, 4), (std::vector<uint32_t>{0, 1}));
}

TEST(Dataset, CoalesceMinimumFragmentChoosesAdjacentIntervalWithoutDroppingBuckets) {
    // A small middle interval joins its smaller predecessor when the next block
    // is larger; otherwise it joins the next interval, even across the target.
    EXPECT_EQ(coalesce_shuffle_boundaries({6, 1, 8}, 6, 2), (std::vector<uint32_t>{0, 2, 3}));
    EXPECT_EQ(coalesce_shuffle_boundaries({4, 1, 4}, 4, 2), (std::vector<uint32_t>{0, 1, 3}));
    EXPECT_EQ(coalesce_shuffle_boundaries({0, 4, 0, 1}, 4, 2), (std::vector<uint32_t>{0, 4}));
    EXPECT_EQ(coalesce_shuffle_boundaries({0, 0}, 4, 4), (std::vector<uint32_t>{0, 2}));
}

TEST(Dataset, CoalesceOverflowRejectsWithoutMutatingInputsAndSubsequentCallsRemainUsable) {
    const std::vector<uint64_t> sizes{1, UINT64_MAX};
    try {
        (void)coalesce_shuffle_boundaries(sizes, UINT64_MAX, 2);
        FAIL() << "overflowing merged interval was accepted";
    } catch (const std::runtime_error &error) {
        EXPECT_EQ(std::string(error.what()), "dataset graph: coalesce statistics overflow");
    }
    EXPECT_EQ(sizes, (std::vector<uint64_t>{1, UINT64_MAX}));
    EXPECT_EQ(coalesce_shuffle_boundaries(sizes, UINT64_MAX, 1), (std::vector<uint32_t>{0, 1, 2}));
    EXPECT_EQ(coalesce_shuffle_boundaries({UINT64_MAX}, UINT64_MAX, 0), (std::vector<uint32_t>{0, 1}));
}

TEST(Dataset, CoalesceParallelismRoundsSharesAndTargetsRespectMinimumAndAdvisory) {
    EXPECT_EQ(coalesce_group_parallelism({1, 1, 1}, 2), (std::vector<uint32_t>{1, 1, 1}));
    EXPECT_EQ(coalesce_group_parallelism({1, 3}, 2), (std::vector<uint32_t>{1, 2}));
    EXPECT_EQ(coalesce_shuffle_targets({5}, 100, 1, 2), (std::vector<uint64_t>{3}));
    EXPECT_EQ(coalesce_shuffle_targets({0, 0}, 100, 7, 2), (std::vector<uint64_t>{7, 7}));
    EXPECT_EQ(coalesce_shuffle_targets({1000}, 10, 1, 2), (std::vector<uint64_t>{10}));
    EXPECT_EQ(coalesce_shuffle_targets({1}, 10, 7, 2), (std::vector<uint64_t>{7}));
}

TEST(Dataset, NativeRange) {
    native_range_contracts();
}

TEST(Dataset, TrackerTableHandoff) {
    tracker_table_handoff();
}

struct SelectedOutputFixture {
    ExecutionPlan coalesced_plan;
    std::vector<ResultManifest> selected;

    SelectedOutputFixture() {
        const LogicalSchema schema{{1, "key", {}, true}, {2, "value", {}, true}};
        const std::vector<PlanInput> inputs{{"file:///tmp/source-a.parquet", {}}, {"file:///tmp/source-b.parquet", {}}};
        coalesced_plan.partition_count=4;coalesced_plan.result_stage=11;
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
        for (uint32_t task = 0; task < 2; ++task) {
            ResultManifest manifest{{"q", 7, task, 0}, {}};
            for (uint32_t bucket = 0; bucket < 4; ++bucket)
                manifest.outputs.push_back({bucket, "/tmp/map-" + std::to_string(task) + "-" + std::to_string(bucket), bucket, 10});
            selected.push_back(manifest);
        }
    }
};

TEST(Dataset, SelectedOutputPlanValidation) {
    SelectedOutputFixture fixture;
    const auto &coalesced_plan = fixture.coalesced_plan;
    shuffle_plan_adoption(coalesced_plan);
    check(encode_plan(decode_plan(encode_plan(coalesced_plan,"q"),"q"),"q")==encode_plan(coalesced_plan,"q"));
    auto split=coalesced_plan;std::swap(split.stages[1].tasks[0].inputs[0],split.stages[1].tasks[1].inputs[0]);
    rejects([&]{validate_plan(split);});
    auto incomplete=coalesced_plan;incomplete.stages[1].tasks[0].inputs.pop_back();
    rejects([&]{validate_plan(incomplete);});
}

TEST(Dataset, SelectedOutputGenerationAndInvalidation) {
    SelectedOutputFixture fixture;
    const auto &coalesced_plan = fixture.coalesced_plan;
    auto &selected = fixture.selected;
    OutputTracker runtime(coalesced_plan, "q", std::string(64, 'a'));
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

TEST(Dataset, SnapshotLifetime) {
    SelectedOutputFixture fixture;
    tracker_snapshot_lifetime(fixture.coalesced_plan, fixture.selected);
}

TEST(Dataset, InputSnapshot) {
    SelectedOutputFixture fixture;
    tracker_input_snapshot(fixture.coalesced_plan, fixture.selected);
}

TEST(Dataset, JobRebinding) {
    SelectedOutputFixture fixture;
    tracker_job_rebinding(fixture.coalesced_plan, fixture.selected);
}

TEST(Dataset, LocationRejections) {
    SelectedOutputFixture fixture;
    tracker_location_rejections(fixture.coalesced_plan, fixture.selected);
}


namespace {
class OutputTrackerContracts : public ::testing::Test {
protected:
    ExecutionPlan plan;
    std::unique_ptr<OutputTracker> tracker;
    void SetUp() override {
        // Owned metadata only: these source names are never opened by this UT.
        plan = lemo::test::native_shuffle_tasks({"/fixture/a.parquet", "/fixture/b.parquet"}, 2);
        tracker = std::make_unique<OutputTracker>(plan, "q", std::string(64, 'a'));
    }
    SelectedTaskOutput output(uint32_t task, uint32_t attempt = 0) const {
        ResultManifest manifest{{"q", 0, task, attempt}, {}};
        for (uint32_t bucket = 0; bucket < 2; ++bucket) {
            const auto key = remote_task_key(manifest.identity) + output_suffix(0, bucket);
            manifest.outputs.push_back({bucket, std::filesystem::path("/objects") / key, bucket + 3, (bucket + 1) * 10});
        }
        return tracked(manifest);
    }
    void select_all() {
        ASSERT_TRUE(tracker->register_selected(output(0)));
        ASSERT_TRUE(tracker->register_selected(output(1)));
        ASSERT_NE(tracker->complete(0), nullptr);
    }
    void expect_ready_unchanged(const std::shared_ptr<const Materialization> &snapshot,
                                const SelectedTaskOutput *first, const SelectedTaskOutput *second) {
        EXPECT_EQ(tracker->epoch(), 2u);
        EXPECT_EQ(tracker->selected_count(0), 2u);
        ASSERT_TRUE(tracker->ready(0));
        EXPECT_EQ(tracker->selected(0, 0), first);
        EXPECT_EQ(tracker->selected(0, 1), second);
        EXPECT_EQ(tracker->materialization_snapshot(0), snapshot);
        EXPECT_EQ(tracker->complete(0), snapshot.get());
        EXPECT_EQ(snapshot->generation, 1u);
        EXPECT_EQ(snapshot->blocks.size(), 4u);
    }
};
}

TEST_F(OutputTrackerContracts, IdenticalReplayKeepsSelectedOwnerAndCompletedGeneration) {
    auto caller = output(0);
    const auto original = caller;
    ASSERT_TRUE(tracker->register_selected(caller));
    const auto *owner = tracker->selected(0, 0);
    ASSERT_NE(owner, nullptr);
    caller.sha256[0] = std::string(64, 'c');
    caller.sources[0].fallback_key = "caller-mutated";
    caller.local.outputs[0].rows = 999;
    EXPECT_EQ(owner->sha256[0], std::string(64, 'b'));
    EXPECT_EQ(owner->local.outputs[0].rows, 3u);
    EXPECT_NE(owner->sources[0].fallback_key, "caller-mutated");
    EXPECT_FALSE(tracker->register_selected(original));
    EXPECT_EQ(tracker->epoch(), 1u);
    EXPECT_EQ(tracker->selected(0, 0), owner);
    ASSERT_TRUE(tracker->register_selected(output(1)));
    ASSERT_NE(tracker->complete(0), nullptr);
    const auto snapshot = tracker->materialization_snapshot(0);
    const auto *peer = tracker->selected(0, 1);
    EXPECT_FALSE(tracker->register_selected(original));
    expect_ready_unchanged(snapshot, owner, peer);
}

TEST_F(OutputTrackerContracts, ConflictingValidMetadataCannotReplaceACompletedSelection) {
    ASSERT_NO_FATAL_FAILURE(select_all());
    const auto snapshot = tracker->materialization_snapshot(0);
    const auto *first = tracker->selected(0, 0), *second = tracker->selected(0, 1);
    const std::vector<std::pair<std::string, std::function<void(SelectedTaskOutput &)>>> mutations{
        {"digest", [](auto &value) { value.sha256[0] = std::string(64, 'c'); }},
        {"rows", [](auto &value) { ++value.local.outputs[0].rows; }},
        {"bytes", [](auto &value) { ++value.local.outputs[0].bytes; ++value.sources[0].bytes; }},
        {"incarnation", [](auto &value) { value.worker.incarnation = "new-incarnation"; }},
        {"registration", [](auto &value) { value.worker.registration = "new-registration"; }},
        {"fallback", [](auto &value) { value.sources[0].fallback_key = "another-mirror"; }},
        {"higher-attempt", [&](auto &value) { value = output(0, 1); }}
    };
    for (const auto &[name, mutate] : mutations) {
        SCOPED_TRACE(name);
        auto candidate = output(0); mutate(candidate);
        EXPECT_THROW(tracker->register_selected(candidate), std::invalid_argument);
        expect_ready_unchanged(snapshot, first, second);
        EXPECT_EQ(first->sha256[0], std::string(64, 'b'));
        EXPECT_EQ(first->local.outputs[0].rows, 3u);
        EXPECT_EQ(first->local.outputs[0].bytes, 10u);
        EXPECT_FALSE(tracker->register_selected(output(0)));
    }
}

TEST_F(OutputTrackerContracts, ForeignQueryUnknownStageAndUnknownTaskCannotDisturbReadyOutputs) {
    ASSERT_NO_FATAL_FAILURE(select_all());
    const auto snapshot = tracker->materialization_snapshot(0);
    const auto *first = tracker->selected(0, 0), *second = tracker->selected(0, 1);
    for (unsigned mode = 0; mode < 3; ++mode) {
        SCOPED_TRACE(mode);
        auto candidate = output(0);
        if (mode == 0) candidate.local.identity.query_id = "foreign";
        if (mode == 1) candidate.local.identity.stage_id = 99;
        if (mode == 2) candidate.local.identity.task_id = 99;
        EXPECT_THROW(tracker->register_selected(candidate), std::invalid_argument);
        expect_ready_unchanged(snapshot, first, second);
    }
    EXPECT_FALSE(tracker->register_selected(output(1)));
    expect_ready_unchanged(snapshot, first, second);
}

TEST_F(OutputTrackerContracts, InvalidPeerReceiptLeavesSiblingAndAttemptAdmissionUnchanged) {
    const std::vector<std::pair<std::string, std::function<void(SelectedTaskOutput &)>>> mutations{
        {"missing-partition", [](auto &value) { value.local.outputs.pop_back(); }},
        {"duplicate-partition", [](auto &value) { value.local.outputs[1].partition = 0; }},
        {"unknown-port", [](auto &value) { value.local.outputs[0].port = 9; }},
        {"missing-hash", [](auto &value) { value.sha256.pop_back(); }},
        {"short-hash", [](auto &value) { value.sha256[0] = std::string(63, 'b'); }},
        {"invalid-hash", [](auto &value) { value.sha256[0] = std::string(64, 'G'); }},
        {"source-owner", [](auto &value) { ++value.sources[0].owner.port; }},
        {"source-key", [](auto &value) { value.sources[0].key += "-foreign"; }},
        {"source-bytes", [](auto &value) { ++value.sources[0].bytes; }},
        {"source-origin", [](auto &value) { value.sources[0].origin = InputOrigin::Unknown; }},
        {"missing-location", [](auto &value) { value.sources.pop_back(); }},
        {"fallback-endpoint", [](auto &value) { value.sources[0].fallback.port = 0; }}
    };
    ASSERT_TRUE(tracker->register_selected(output(0)));
    const auto *sibling = tracker->selected(0, 0);
    for (const auto &[name, mutate] : mutations) {
        SCOPED_TRACE(name);
        // A rejected future Attempt must not poison admission of valid Attempt 0.
        auto candidate = output(1, 99); mutate(candidate);
        // Receipt validation and location validation have distinct error owners.
        EXPECT_THROW(tracker->register_selected(candidate), std::exception);
        EXPECT_EQ(tracker->epoch(), 1u);
        EXPECT_EQ(tracker->selected_count(0), 1u);
        EXPECT_EQ(tracker->selected(0, 0), sibling);
        EXPECT_EQ(tracker->selected(0, 1), nullptr);
        EXPECT_FALSE(tracker->ready(0));
    }
    ASSERT_TRUE(tracker->register_selected(output(1)));
    const auto *view = tracker->complete(0);
    ASSERT_NE(view, nullptr);
    EXPECT_EQ(view->generation, 1u);
    EXPECT_EQ(view->blocks.size(), 4u);
    EXPECT_EQ(tracker->epoch(), 2u);
}

TEST_F(OutputTrackerContracts, IncompleteCompletionDoesNotPublishOrConsumeMaterializationGeneration) {
    EXPECT_THROW(tracker->complete(0), std::invalid_argument);
    EXPECT_EQ(tracker->epoch(), 0u);
    ASSERT_TRUE(tracker->register_selected(output(0)));
    for (unsigned retry = 0; retry < 2; ++retry) {
        EXPECT_THROW(tracker->complete(0), std::invalid_argument);
        EXPECT_THROW(tracker->materialization_snapshot(0), std::invalid_argument);
        EXPECT_THROW(tracker->block({0, 0, 0, 0}), std::invalid_argument);
        EXPECT_EQ(tracker->epoch(), 1u);
        EXPECT_EQ(tracker->selected_count(0), 1u);
        EXPECT_FALSE(tracker->ready(0));
    }
    ASSERT_TRUE(tracker->register_selected(output(1)));
    const auto *view = tracker->complete(0);
    ASSERT_NE(view, nullptr);
    EXPECT_EQ(view->generation, 1u);
    EXPECT_EQ(view->statistics.port_partitions.at({0, 0}).rows, 6u);
    EXPECT_EQ(view->statistics.port_partitions.at({0, 1}).rows, 8u);
}

TEST_F(OutputTrackerContracts, MultipleRepairsFenceEveryOldAttemptAndPreserveSiblingOwnership) {
    ASSERT_NO_FATAL_FAILURE(select_all());
    const auto *sibling = tracker->selected(0, 1);
    for (uint32_t attempt = 1; attempt <= 3; ++attempt) {
        SCOPED_TRACE(attempt);
        const auto old_snapshot = tracker->materialization_snapshot(0);
        const auto previous = output(0, attempt - 1);
        ASSERT_TRUE(tracker->invalidate(previous.local.identity));
        EXPECT_FALSE(tracker->ready(0));
        EXPECT_EQ(tracker->selected_count(0), 1u);
        EXPECT_EQ(tracker->selected(0, 1), sibling);
        EXPECT_FALSE(tracker->invalidate(previous.local.identity));
        EXPECT_THROW(tracker->register_selected(previous), std::invalid_argument);
        ASSERT_TRUE(tracker->register_selected(output(0, attempt)));
        const auto *view = tracker->complete(0);
        ASSERT_NE(view, nullptr);
        EXPECT_EQ(view->generation, attempt + 1u);
        EXPECT_EQ(tracker->epoch(), 2u + 2u * attempt);
        EXPECT_EQ(old_snapshot->generation, attempt);
        for (uint32_t stale = 0; stale < attempt; ++stale) {
            const auto obsolete = output(0, stale);
            EXPECT_FALSE(tracker->invalidate(obsolete.local.identity));
            EXPECT_THROW(tracker->register_selected(obsolete), std::invalid_argument);
        }
        EXPECT_FALSE(tracker->invalidate({"foreign", 0, 0, attempt}));
        EXPECT_FALSE(tracker->invalidate({"q", 99, 0, attempt}));
        EXPECT_FALSE(tracker->invalidate({"q", 0, 99, attempt}));
        EXPECT_FALSE(tracker->invalidate({"q", 0, 0, attempt + 1}));
        EXPECT_EQ(tracker->selected(0, 1), sibling);
        EXPECT_EQ(tracker->complete(0), view);
        EXPECT_EQ(tracker->epoch(), 2u + 2u * attempt);
        const auto block = tracker->block({0, 0, 0, 0});
        ASSERT_TRUE(block);
        EXPECT_EQ(block->producer.attempt_id, attempt);
        EXPECT_EQ(block->output.rows, 3u);
        EXPECT_EQ(block->sha256, std::string(64, 'b'));
        EXPECT_EQ(block->source.key, output(0, attempt).sources[0].key);
    }
}

TEST_F(OutputTrackerContracts, InvalidJobRebindingPreservesOwnersAndAllowsNextLegalJob) {
    ASSERT_NO_FATAL_FAILURE(select_all());
    const auto snapshot = tracker->materialization_snapshot(0);
    const auto *first = tracker->selected(0, 0), *second = tracker->selected(0, 1);
    auto changed = plan;
    changed.stages[0].tasks[0].inputs[0].uri += ".changed";
    EXPECT_THROW(tracker->begin_job(make_plan_snapshot(changed, "q")), std::invalid_argument);
    expect_ready_unchanged(snapshot, first, second);
    auto successor = plan;
    successor.stages.back().id = 2; successor.result_stage = 2;
    tracker->begin_job(make_plan_snapshot(successor, "q"));
    EXPECT_FALSE(tracker->ready(0));
    EXPECT_EQ(tracker->selected(0, 0), first);
    EXPECT_EQ(tracker->selected(0, 1), second);
    EXPECT_EQ(tracker->epoch(), 2u);
    const auto *view = tracker->complete(0);
    ASSERT_NE(view, nullptr);
    EXPECT_EQ(view->generation, 2u);
    EXPECT_EQ(snapshot->generation, 1u);
    EXPECT_EQ(tracker->inputs(2).size(), 2u);
}

TEST_F(OutputTrackerContracts, ReleasedTrackerDataLivesUntilLastSnapshotAndInputOwnerExits) {
    ASSERT_NO_FATAL_FAILURE(select_all());
    auto snapshot = tracker->materialization_snapshot(0);
    auto inputs = tracker->inputs(1);
    std::weak_ptr<const ResultManifest> retained = snapshot->blocks.producers.front();
    const auto *selected = tracker->selected(0, 0);
    tracker->release(); tracker->release();
    EXPECT_FALSE(retained.expired());
    ASSERT_EQ(inputs.size(), 2u);
    EXPECT_EQ(inputs.at({0, 0}).get(), selected);
    EXPECT_EQ(inputs.at({0, 0})->local.identity.query_id, "q");
    EXPECT_EQ(snapshot->generation, 1u);
    EXPECT_EQ(snapshot->blocks.size(), 4u);
    EXPECT_THROW(tracker->register_selected(output(0)), std::invalid_argument);
    EXPECT_THROW(tracker->complete(0), std::invalid_argument);
    EXPECT_THROW(tracker->inputs(1), std::invalid_argument);
    EXPECT_FALSE(tracker->invalidate({"q", 0, 0, 0}));
    EXPECT_TRUE(tracker->outputs_on_worker({"127.0.0.1", 9001}, "worker-a").empty());
    snapshot.reset();
    EXPECT_FALSE(retained.expired());
    inputs.clear();
    EXPECT_TRUE(retained.expired());
}

namespace {
class ShuffleManagerContracts : public ::testing::Test {
protected:
    ExecutionPlan plan;
    std::unique_ptr<ShuffleManager> manager;
    void SetUp() override {
        plan = lemo::test::native_shuffle_tasks({"/fixture/a.parquet", "/fixture/b.parquet"}, 2);
        manager = std::make_unique<ShuffleManager>(make_plan_snapshot(plan, "q"));
    }
    ExecutionPlan consumer_revision() const {
        auto next = plan;
        auto &consumer = next.stages.back();
        for (const auto &input : consumer.tasks.back().inputs) {
            consumer.tasks.front().input_ports.front().inputs.push_back(
                static_cast<uint32_t>(consumer.tasks.front().inputs.size()));
            consumer.tasks.front().inputs.push_back(input);
        }
        consumer.tasks.resize(1);
        validate_plan(next);
        return next;
    }
    ExecutionPlan producer_revision(uint32_t task_id) const {
        auto next = plan;
        next.stages.front().tasks.back().id = task_id;
        for (auto &task : next.stages.back().tasks) for (auto &input : task.inputs)
            if (input.producer && input.producer->task_id == 1) input.producer->task_id = task_id;
        validate_plan(next);
        return next;
    }
    void expect_original(const RegisteredExchange *owner) {
        EXPECT_EQ(manager->state(), ShuffleManager::State::Active);
        EXPECT_EQ(&manager->exchange(1), owner);
        const auto *installed = manager->layout(0, 0);
        ASSERT_NE(installed, nullptr);
        EXPECT_EQ(installed, owner);
        EXPECT_EQ(manager->layout(0, 9), nullptr);
        EXPECT_EQ(manager->layout(1, 0), nullptr);
        EXPECT_EQ(installed->id, 1u);
        EXPECT_EQ(installed->stage, 0u);
        EXPECT_EQ(installed->port, 0u);
        EXPECT_EQ(installed->kind, ExchangeKind::Hash);
        EXPECT_EQ(installed->buckets, 2u);
        EXPECT_EQ(installed->producers, (std::set<uint32_t>{0, 1}));
    }
};
}

TEST_F(ShuffleManagerContracts, ConsumerRevisionPreservesRegisteredProducerNodeAcrossRepeatedAdoption) {
    const auto *owner = &manager->exchange(1);
    const auto next = consumer_revision();
    for (unsigned revision = 0; revision < 3; ++revision) {
        auto token = manager->prepare_adoption(next, {1});
        expect_original(owner);
        manager->adopt_plan(std::move(token));
        expect_original(owner);
    }
}

TEST_F(ShuffleManagerContracts, PreparedProducerReplacementOwnsValuesAndDoesNotModifyInstalledLayout) {
    const auto *owner = &manager->exchange(1);
    auto next = producer_revision(9);
    auto token = manager->prepare_adoption(next, {0, 1});
    expect_original(owner);
    // Mutating or discarding the caller's plan cannot reinterpret a prepared token.
    next = producer_revision(17);
    next.stages.clear();
    expect_original(owner);
    manager->adopt_plan(std::move(token));
    const auto &adopted = manager->exchange(1);
    EXPECT_EQ(manager->layout(0, 0), &adopted);
    EXPECT_EQ(adopted.stage, 0u);
    EXPECT_EQ(adopted.buckets, 2u);
    EXPECT_EQ(adopted.producers, (std::set<uint32_t>{0, 9}));
}

TEST_F(ShuffleManagerContracts, MovedConsumedStaleAndForeignTokensLeaveCurrentLayoutUnchanged) {
    const auto *owner = &manager->exchange(1);
    const auto next = consumer_revision();
    auto token = manager->prepare_adoption(next, {1});
    auto stale = manager->prepare_adoption(producer_revision(9), {0, 1});
    auto moved = std::move(token);
    EXPECT_THROW(manager->adopt_plan(std::move(token)), std::invalid_argument);
    expect_original(owner);
    manager->adopt_plan(std::move(moved));
    expect_original(owner);
    EXPECT_THROW(manager->adopt_plan(std::move(moved)), std::invalid_argument);
    EXPECT_THROW(manager->adopt_plan(std::move(stale)), std::invalid_argument);
    expect_original(owner);
    ShuffleManager foreign(make_plan_snapshot(plan, "q"));
    auto foreign_token = foreign.prepare_adoption(producer_revision(17), {0, 1});
    EXPECT_THROW(manager->adopt_plan(std::move(foreign_token)), std::invalid_argument);
    expect_original(owner);
    const auto &foreign_layout = foreign.exchange(1);
    EXPECT_EQ(foreign_layout.producers, (std::set<uint32_t>{0, 1}));
    auto valid = manager->prepare_adoption(next, {1});
    manager->adopt_plan(std::move(valid));
    expect_original(owner);
}

TEST_F(ShuffleManagerContracts, InvalidStageDeclarationsDoNotInvalidateAPreviouslyPreparedLegalToken) {
    struct Candidate {
        const char *name;
        ExecutionPlan plan;
        std::vector<uint32_t> revised, retired;
    };
    auto omitted = plan; omitted.stages.erase(omitted.stages.begin());
    // Malformed layout/declaration inputs are intentional: preparation checks
    // these guards itself; it is not the full plan certification authority.
    std::vector<Candidate> candidates{
        {"duplicate-revised", plan, {1, 1}, {}},
        {"duplicate-retired", plan, {1}, {99, 99}},
        {"revised-and-retired", plan, {0}, {0}},
        {"missing-revised-stage", plan, {99}, {}},
        {"retired-stage-still-present", plan, {1}, {0}},
        {"omitted-retained-producer", omitted, {1}, {}},
        {"undeclared-producer-change", producer_revision(9), {1}, {}}
    };
    const auto *owner = &manager->exchange(1);
    for (const auto &candidate : candidates) {
        SCOPED_TRACE(candidate.name);
        auto valid = manager->prepare_adoption(consumer_revision(), {1});
        EXPECT_THROW(manager->prepare_adoption(candidate.plan, candidate.revised, candidate.retired),
                     std::invalid_argument);
        expect_original(owner);
        // Preparation failure must not advance the revision or consume this token.
        manager->adopt_plan(std::move(valid));
        expect_original(owner);
    }
}

TEST_F(ShuffleManagerContracts, DuplicateExchangeAndPortMetadataRejectBeforeAnyLayoutReplacement) {
    auto duplicate_exchange = plan;
    duplicate_exchange.stages.back().exchanges = duplicate_exchange.stages.front().exchanges;
    auto duplicate_port = plan;
    auto extra = duplicate_port.stages.front().exchanges.front(); extra.id = 9;
    duplicate_port.stages.front().exchanges.push_back(extra);
    auto duplicate_stage = plan; duplicate_stage.stages.push_back(plan.stages.back());
    const auto *owner = &manager->exchange(1);
    for (const auto &candidate : {duplicate_exchange, duplicate_port, duplicate_stage}) {
        auto valid = manager->prepare_adoption(consumer_revision(), {1});
        EXPECT_THROW(manager->prepare_adoption(candidate, {0, 1}), std::invalid_argument);
        expect_original(owner);
        manager->adopt_plan(std::move(valid));
        expect_original(owner);
    }
}

TEST_F(ShuffleManagerContracts, CertifiedProducerRetirementReplacesBothExchangeAndPortIndexes) {
    auto next = plan;
    next.stages.front().id = 2;
    next.stages.front().exchanges.front().id = 3;
    for (auto &task : next.stages.back().tasks) {
        task.input_ports.front().exchange = 3;
        for (auto &input : task.inputs) if (input.producer) input.producer->stage_id = 2;
    }
    validate_plan(next);
    const auto *owner = &manager->exchange(1);
    auto token = manager->prepare_adoption(next, {2, 1}, {0});
    expect_original(owner);
    manager->adopt_plan(std::move(token));
    EXPECT_EQ(manager->layout(0, 0), nullptr);
    EXPECT_THROW(manager->exchange(1), std::invalid_argument);
    const auto &replacement = manager->exchange(3);
    EXPECT_EQ(manager->layout(2, 0), &replacement);
    EXPECT_EQ(replacement.id, 3u);
    EXPECT_EQ(replacement.stage, 2u);
    EXPECT_EQ(replacement.port, 0u);
    EXPECT_EQ(replacement.kind, ExchangeKind::Hash);
    EXPECT_EQ(replacement.buckets, 2u);
    EXPECT_EQ(replacement.producers, (std::set<uint32_t>{0, 1}));
    EXPECT_EQ(manager->layout(1, 0), nullptr);
    auto valid = manager->prepare_adoption(next, {1});
    manager->adopt_plan(std::move(valid));
    EXPECT_EQ(manager->layout(2, 0), &replacement);
}

TEST_F(ShuffleManagerContracts, ManagerMoveTransfersTokenAuthorityAndReplacementFencesOldTokens) {
    const auto *owner = &manager->exchange(1);
    auto token = manager->prepare_adoption(consumer_revision(), {1});
    ShuffleManager moved(std::move(*manager));
    EXPECT_THROW(manager->prepare_adoption(plan, {1}), std::invalid_argument);
    moved.adopt_plan(std::move(token));
    EXPECT_EQ(&moved.exchange(1), owner);
    EXPECT_EQ(moved.layout(0, 0), owner);
    EXPECT_EQ(moved.exchange(1).producers, (std::set<uint32_t>{0, 1}));
    auto obsolete = moved.prepare_adoption(producer_revision(9), {0, 1});
    moved = ShuffleManager(make_plan_snapshot(plan, "q"));
    const auto *fresh = &moved.exchange(1);
    EXPECT_THROW(moved.adopt_plan(std::move(obsolete)), std::invalid_argument);
    EXPECT_EQ(&moved.exchange(1), fresh);
    EXPECT_EQ(moved.exchange(1).producers, (std::set<uint32_t>{0, 1}));
    auto valid = moved.prepare_adoption(consumer_revision(), {1});
    moved.adopt_plan(std::move(valid));
    EXPECT_EQ(&moved.exchange(1), fresh);
}

TEST_F(ShuffleManagerContracts, RetirementAndReleaseFenceLookupPreparationAndAdoption) {
    const auto *owner = &manager->exchange(1);
    auto valid = manager->prepare_adoption(consumer_revision(), {1});
    EXPECT_THROW(manager->release(), std::invalid_argument);
    expect_original(owner);
    manager->adopt_plan(std::move(valid));
    expect_original(owner);
    auto retiring = manager->prepare_adoption(producer_revision(9), {0, 1});
    auto releasing = manager->prepare_adoption(producer_revision(17), {0, 1});
    manager->retire(); manager->retire();
    EXPECT_EQ(manager->state(), ShuffleManager::State::Retiring);
    EXPECT_THROW(manager->require_active(), std::invalid_argument);
    EXPECT_THROW(manager->exchange(1), std::invalid_argument);
    EXPECT_THROW(manager->layout(0, 0), std::invalid_argument);
    EXPECT_THROW(manager->prepare_adoption(plan, {1}), std::invalid_argument);
    EXPECT_THROW(manager->adopt_plan(std::move(retiring)), std::invalid_argument);
    EXPECT_EQ(manager->state(), ShuffleManager::State::Retiring);
    manager->release(); manager->release(); manager->retire();
    EXPECT_EQ(manager->state(), ShuffleManager::State::Released);
    EXPECT_THROW(manager->require_active(), std::invalid_argument);
    EXPECT_THROW(manager->exchange(1), std::invalid_argument);
    EXPECT_THROW(manager->layout(0, 0), std::invalid_argument);
    EXPECT_THROW(manager->prepare_adoption(plan, {1}), std::invalid_argument);
    EXPECT_THROW(manager->adopt_plan(std::move(releasing)), std::invalid_argument);
    EXPECT_EQ(manager->state(), ShuffleManager::State::Released);
    ShuffleManager independent(make_plan_snapshot(plan, "q"));
    EXPECT_EQ(independent.state(), ShuffleManager::State::Active);
    EXPECT_EQ(independent.exchange(1).producers, (std::set<uint32_t>{0, 1}));
}

namespace {
class AdaptivePlanStateContracts : public ::testing::Test {
protected:
    ExecutionPlan plan;
    std::shared_ptr<const ExecutionPlanSnapshot> initial;
    std::unique_ptr<OutputTracker> outputs;
    std::unique_ptr<AdaptivePlanState> state;
    void SetUp() override {
        plan = test::native_shuffle_tasks({"/fixture/a.parquet", "/fixture/b.parquet"}, 2);
        initial = make_plan_snapshot(plan, "q");
        outputs = std::make_unique<OutputTracker>(initial, "q", initial->sha256());
        for (uint32_t task = 0; task < 2; ++task) {
            ResultManifest manifest{{"q", 0, task, 0}, {
                {0, "/objects/map-" + std::to_string(task) + "-0", 2, 10},
                {1, "/objects/map-" + std::to_string(task) + "-1", 3, 20}}};
            ASSERT_TRUE(outputs->register_selected(tracked(manifest)));
        }
        ASSERT_NE(outputs->complete(0), nullptr);
        state = std::make_unique<AdaptivePlanState>(initial);
    }
    AdaptivePlanState::CurrentMaterialization lookup() const {
        return [this](uint32_t stage) -> std::shared_ptr<const Materialization> {
            return stage == 0 && outputs->ready(0) ? outputs->materialization_snapshot(0) : nullptr;
        };
    }
    SourceAdaptiveRevision proposal(const AdaptivePlanState &owner) const {
        const auto base = owner.validated_plan().snapshot();
        auto next = base->plan();
        auto &consumer = next.stages.back();
        if (consumer.tasks.size() == 2) {
            for (const auto &input : consumer.tasks.back().inputs) {
                consumer.tasks.front().input_ports.front().inputs.push_back(
                    static_cast<uint32_t>(consumer.tasks.front().inputs.size()));
                consumer.tasks.front().inputs.push_back(input);
            }
            consumer.tasks.resize(1);
        } else consumer.tasks = plan.stages.back().tasks;
        const auto source = lookup()(0);
        if (!source) throw std::runtime_error("fixture requires a ready producer");
        AdaptiveResultPlan decision;
        decision.snapshot = make_plan_snapshot(std::move(next), "q", base);
        decision.consumer_stage = 1; decision.revised_stages = {1};
        decision.query_id = "q"; decision.original_plan_sha256 = initial->sha256();
        decision.producer_stage = 0; decision.producer_generation = source->generation;
        decision.selected = source->statistics.selected; decision.rule = AdaptiveRule::SourceReplan;
        return {base, std::move(decision), {}, {source}};
    }
    void expect_initial() const {
        const auto proof = state->validated_plan();
        EXPECT_EQ(proof.snapshot(), initial);
        EXPECT_EQ(proof.base(), initial);
        EXPECT_FALSE(proof.graph_replacement());
        EXPECT_TRUE(proof.retired_stages().empty());
    }
};
}

TEST_F(AdaptivePlanStateContracts, PrepareAndCapabilityRejectionDoNotPublishPlanOrChangeSource) {
    const auto source = lookup()(0);
    const auto candidate = proposal(*state);
    AdaptiveDecisionDiagnostic diagnostic;
    unsigned admissions = 0;
    auto denied = state->prepare_source_revision(candidate, lookup(), [&](const AdaptivePlanRevision &value) {
        ++admissions;
        EXPECT_EQ(value.snapshot, candidate.decision.snapshot);
        EXPECT_EQ(value.revised_stages, (std::vector<uint32_t>{1}));
        EXPECT_EQ(value.rule, AdaptiveRule::SourceReplan);
        return false;
    }, &diagnostic);
    EXPECT_FALSE(denied);
    EXPECT_EQ(admissions, 1u);
    EXPECT_STREQ(diagnostic.outcome, "worker-capability-rejected");
    expect_initial();
    EXPECT_EQ(lookup()(0), source);
    EXPECT_EQ(outputs->epoch(), 2u);
    auto prepared = state->prepare_source_revision(candidate, lookup(), {}, &diagnostic);
    ASSERT_TRUE(prepared);
    EXPECT_STREQ(diagnostic.outcome, "admitted");
    EXPECT_EQ(prepared->proof().base(), initial);
    EXPECT_EQ(prepared->proof().snapshot(), candidate.decision.snapshot);
    EXPECT_TRUE(prepared->proof().graph_replacement());
    expect_initial();
    unsigned installations = 0;
    state->commit_revision(std::move(*prepared), [&](const auto &value) {
        ++installations;
        EXPECT_EQ(state->validated_plan().snapshot(), initial);
        EXPECT_EQ(value.revision().snapshot, candidate.decision.snapshot);
    }, lookup());
    EXPECT_EQ(installations, 1u);
    EXPECT_EQ(state->validated_plan().snapshot(), candidate.decision.snapshot);
    EXPECT_EQ(state->validated_plan().base(), initial);
    EXPECT_EQ(lookup()(0), source);
    EXPECT_EQ(outputs->epoch(), 2u);
}

TEST_F(AdaptivePlanStateContracts, InvalidIdentityAndMaterializationBindingsRejectBeforeAdmission) {
    const auto source = lookup()(0);
    const std::vector<std::pair<std::string, std::function<void(SourceAdaptiveRevision &)>>> mutations{
        {"null-base", [](auto &value) { value.base.reset(); }},
        {"equivalent-foreign-base", [&](auto &value) { value.base = make_plan_snapshot(plan, "q"); }},
        {"null-candidate", [](auto &value) { value.decision.snapshot.reset(); }},
        {"query", [](auto &value) { value.decision.query_id = "foreign"; }},
        {"original-digest", [](auto &value) {
            auto &digest = value.decision.original_plan_sha256;
            digest[0] = digest[0] == 'a' ? 'b' : 'a';
        }},
        {"generation", [](auto &value) { ++value.decision.producer_generation; }},
        {"selected-attempt", [](auto &value) { ++value.decision.selected[0].attempt_id; }},
        {"missing-sources", [](auto &value) { value.sources.clear(); }},
        {"null-source", [](auto &value) { value.sources[0].reset(); }},
        {"duplicate-source", [](auto &value) { value.sources.push_back(value.sources[0]); }},
        {"copied-source", [](auto &value) {
            value.sources[0] = std::make_shared<const Materialization>(*value.sources[0]);
        }}
    };
    unsigned admissions = 0;
    for (const auto &[name, mutate] : mutations) {
        SCOPED_TRACE(name);
        auto candidate = proposal(*state); mutate(candidate);
        EXPECT_THROW(state->prepare_source_revision(candidate, lookup(), [&](const auto &) {
            ++admissions; return true;
        }), std::runtime_error);
        expect_initial();
        EXPECT_EQ(lookup()(0), source);
        EXPECT_EQ(outputs->epoch(), 2u);
    }
    EXPECT_EQ(admissions, 0u);
    auto valid = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(valid);
    unsigned installations = 0;
    state->commit_revision(std::move(*valid), [&](const auto &) { ++installations; }, lookup());
    EXPECT_EQ(installations, 1u);
}

TEST_F(AdaptivePlanStateContracts, UndeclaredOrConflictingRevisionDomainsRejectWithoutReplacingBase) {
    const std::vector<std::pair<std::string, std::function<void(SourceAdaptiveRevision &)>>> mutations{
        {"omitted-consumer", [](auto &value) { value.decision.revised_stages.clear(); }},
        {"duplicate-revised", [](auto &value) { value.decision.revised_stages = {1, 1}; }},
        {"absent-revised", [](auto &value) { value.decision.revised_stages = {1, 99}; }},
        {"selected-producer-revised", [](auto &value) { value.decision.revised_stages = {0, 1}; }},
        {"selected-producer-retired", [](auto &value) { value.retired_stages = {0}; }},
        {"undeclared-computation", [](auto &value) { value.changed_computations = {0}; }},
        {"duplicate-computation", [](auto &value) { value.changed_computations = {1, 1}; }},
        {"undeclared-producer-change", [&](auto &value) {
            auto changed = value.decision.snapshot->plan();
            changed.stages[0].tasks[0].inputs[0].uri += ".changed";
            value.decision.snapshot = make_plan_snapshot(std::move(changed), "q", initial);
        }}
    };
    unsigned admissions = 0;
    for (const auto &[name, mutate] : mutations) {
        SCOPED_TRACE(name);
        auto candidate = proposal(*state); mutate(candidate);
        EXPECT_THROW(state->prepare_source_revision(candidate, lookup(), [&](const auto &) {
            ++admissions; return true;
        }), std::runtime_error);
        expect_initial();
        EXPECT_TRUE(outputs->ready(0));
        EXPECT_EQ(outputs->selected_count(0), 2u);
    }
    EXPECT_EQ(admissions, 0u);
    auto valid = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(valid);
    state->commit_revision(std::move(*valid), [](const auto &) {}, lookup());
    EXPECT_NE(state->validated_plan().snapshot(), initial);
    EXPECT_EQ(outputs->epoch(), 2u);
}

TEST_F(AdaptivePlanStateContracts, ForeignMovedConsumedAndStaleTokensNeverInvokeInstallation) {
    auto foreign = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(foreign);
    AdaptivePlanState other(initial);
    unsigned installations = 0;
    const auto install = [&](const auto &) { ++installations; };
    EXPECT_THROW(other.commit_revision(std::move(*foreign), install, lookup()), std::runtime_error);
    EXPECT_EQ(other.validated_plan().snapshot(), initial);
    expect_initial();
    auto token = state->prepare_source_revision(proposal(*state), lookup(), {});
    auto stale = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(token); ASSERT_TRUE(stale);
    const auto next = token->proof().snapshot();
    auto moved = std::move(*token);
    EXPECT_THROW(state->commit_revision(std::move(*token), install, lookup()), std::runtime_error);
    expect_initial(); EXPECT_EQ(installations, 0u);
    state->commit_revision(std::move(moved), install, lookup());
    EXPECT_EQ(installations, 1u);
    EXPECT_EQ(state->validated_plan().snapshot(), next);
    EXPECT_THROW(state->commit_revision(std::move(moved), install, lookup()), std::runtime_error);
    EXPECT_THROW(state->commit_revision(std::move(*stale), install, lookup()), std::runtime_error);
    EXPECT_EQ(installations, 1u);
    EXPECT_EQ(state->validated_plan().snapshot(), next);
    auto valid = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(valid);
    state->commit_revision(std::move(*valid), install, lookup());
    EXPECT_EQ(installations, 2u);
}

TEST_F(AdaptivePlanStateContracts, AdmissionTimeInvalidationRejectsEvenWhenWorkerAdmissionReturnsFalse) {
    for (bool admitted : {false, true}) {
        SCOPED_TRACE(admitted);
        AdaptivePlanState owner(initial);
        const auto original = lookup()(0);
        ASSERT_NE(original, nullptr);
        auto repaired = outputs->selected(0, 0)->local;
        unsigned admissions = 0;
        EXPECT_THROW(owner.prepare_source_revision(proposal(owner), lookup(), [&](const auto &) {
            ++admissions;
            EXPECT_TRUE(outputs->invalidate(repaired.identity));
            return admitted;
        }), std::runtime_error);
        EXPECT_EQ(admissions, 1u);
        EXPECT_EQ(owner.validated_plan().snapshot(), initial);
        EXPECT_EQ(lookup()(0), nullptr);
        EXPECT_FALSE(outputs->ready(0));
        EXPECT_EQ(outputs->selected_count(0), 1u);
        EXPECT_EQ(original->statistics.selected[0], repaired.identity);
        // Admission failure does not roll back a real OutputTracker invalidation.
        ++repaired.identity.attempt_id;
        ASSERT_TRUE(outputs->register_selected(tracked(repaired)));
        ASSERT_NE(outputs->complete(0), nullptr);
        EXPECT_EQ(lookup()(0)->generation, original->generation + 1);
        auto valid = owner.prepare_source_revision(proposal(owner), lookup(), {});
        ASSERT_TRUE(valid);
        unsigned installations = 0;
        owner.commit_revision(std::move(*valid), [&](const auto &) { ++installations; }, lookup());
        EXPECT_EQ(installations, 1u);
    }
}

TEST_F(AdaptivePlanStateContracts, MissingCommitHooksOrChangedSourceRejectBeforeInstallationAndAllowRetry) {
    const auto source = lookup()(0);
    unsigned installations = 0;
    const auto install = [&](const auto &) { ++installations; };
    for (unsigned mode = 0; mode < 4; ++mode) {
        SCOPED_TRACE(mode);
        auto token = state->prepare_source_revision(proposal(*state), lookup(), {});
        ASSERT_TRUE(token);
        if (mode == 0) {
            EXPECT_THROW(state->commit_revision(std::move(*token), {}, lookup()), std::runtime_error);
        } else if (mode == 1) {
            EXPECT_THROW(state->commit_revision(std::move(*token), install), std::runtime_error);
        } else {
            const auto replacement = mode == 2 ? std::make_shared<const Materialization>(*source) : nullptr;
            AdaptivePlanState::CurrentMaterialization changed = [replacement](uint32_t) { return replacement; };
            EXPECT_THROW(state->commit_revision(std::move(*token), install, changed), std::runtime_error);
        }
        expect_initial();
        EXPECT_EQ(installations, 0u);
        EXPECT_EQ(lookup()(0), source);
    }
    auto valid = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(valid);
    state->commit_revision(std::move(*valid), install, lookup());
    EXPECT_EQ(installations, 1u);
    EXPECT_EQ(lookup()(0), source);
}

TEST_F(AdaptivePlanStateContracts, InstallationFailurePreservesOriginalExceptionAndLeavesPlanUnpublished) {
    const auto source = lookup()(0);
    auto token = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(token);
    const auto failure = std::make_exception_ptr(std::runtime_error("installation stopped"));
    unsigned installations = 0;
    try {
        state->commit_revision(std::move(*token), [&](const auto &) {
            ++installations; std::rethrow_exception(failure);
        }, lookup());
        FAIL() << "failed installation published a revision";
    } catch (...) { EXPECT_EQ(std::current_exception(), failure); }
    expect_initial();
    EXPECT_EQ(installations, 1u);
    EXPECT_EQ(lookup()(0), source);
    EXPECT_EQ(outputs->epoch(), 2u);
    auto valid = state->prepare_source_revision(proposal(*state), lookup(), {});
    ASSERT_TRUE(valid);
    const auto next = valid->proof().snapshot();
    state->commit_revision(std::move(*valid), [&](const auto &) { ++installations; }, lookup());
    EXPECT_EQ(installations, 2u);
    EXPECT_EQ(state->validated_plan().snapshot(), next);
}

TEST_F(AdaptivePlanStateContracts, RejectionAndInstallationFailuresDoNotConsumeThe64SuccessfulRevisionBudget) {
    AdaptiveDecisionDiagnostic diagnostic;
    unsigned admissions = 0, installations = 0;
    const auto source = lookup()(0);
    for (unsigned rejected = 0; rejected < 3; ++rejected) {
        EXPECT_FALSE(state->prepare_source_revision(proposal(*state), lookup(), [&](const auto &) {
            ++admissions; return false;
        }, &diagnostic));
        EXPECT_STREQ(diagnostic.outcome, "worker-capability-rejected");
    }
    for (unsigned failed = 0; failed < 3; ++failed) {
        auto token = state->prepare_source_revision(proposal(*state), lookup(), [&](const auto &) {
            ++admissions; return true;
        });
        ASSERT_TRUE(token);
        EXPECT_THROW(state->commit_revision(std::move(*token), [&](const auto &) {
            ++installations; throw std::runtime_error("installation failed before publication");
        }, lookup()), std::runtime_error);
        expect_initial();
    }
    for (unsigned revision = 0; revision < 64; ++revision) {
        SCOPED_TRACE(revision);
        const auto candidate = proposal(*state);
        // Keep 64 small revisions far below the separate 64 MiB byte budget.
        ASSERT_LT(candidate.decision.snapshot->wire_size().quoted().bytes, 256u * 1024u);
        const auto base = state->validated_plan().snapshot();
        auto token = state->prepare_source_revision(candidate, lookup(), [&](const auto &) {
            ++admissions; return true;
        }, &diagnostic);
        ASSERT_TRUE(token);
        EXPECT_STREQ(diagnostic.outcome, "admitted");
        EXPECT_EQ(state->validated_plan().snapshot(), base);
        state->commit_revision(std::move(*token), [&](const auto &) { ++installations; }, lookup());
        EXPECT_EQ(state->validated_plan().snapshot(), candidate.decision.snapshot);
        EXPECT_EQ(state->validated_plan().base(), base);
        EXPECT_EQ(lookup()(0), source);
    }
    const auto final = state->validated_plan().snapshot();
    EXPECT_FALSE(state->prepare_source_revision(proposal(*state), lookup(), [&](const auto &) {
        ++admissions; return true;
    }, &diagnostic));
    EXPECT_STREQ(diagnostic.outcome, "revision-count-limit");
    EXPECT_EQ(admissions, 70u);
    EXPECT_EQ(installations, 67u);
    EXPECT_EQ(state->validated_plan().snapshot(), final);
    EXPECT_EQ(outputs->epoch(), 2u);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
