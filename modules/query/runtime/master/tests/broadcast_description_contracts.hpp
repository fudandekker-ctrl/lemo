
void master_broadcast_description_cases() {
    using namespace lemo::master_detail;
    auto task=broadcast_task_value();
    PlanTask planned;planned.id=task.spec.identity.task_id;
    planned.inputs={PlanInput{"",ProducerPartition{7,0,0,0},false,{}}};
    planned.input_ports={{task.spec.input_ports[0].port,{0},PartitionReadKind::Broadcast,11}};
    auto selected=std::make_shared<SelectedTaskOutput>();
    selected->local.identity=task.broadcasts[0].blocks[0].producer;
    selected->local.outputs={{0,"/producer",1,128,0}};
    selected->sources=task.files;selected->sha256={task.input_sha256.at(0)};
    selected->worker.incarnation="producer-incarnation";selected->output_indices[std::make_pair(0,0)]=0;
    auto snapshot=std::make_shared<const OutputTracker::InputSnapshot>(OutputTracker::InputSnapshot{{{7,0},selected}});
    auto budget=std::make_shared<BroadcastDescriptionBudget>();
    StageBroadcastDescriptions cache(budget,snapshot);
    check(&cache.inputs()==snapshot.get(),"broadcast preparation copied the selected input map");
    auto *first=cache.prepare(planned,task.spec);check(first,"common description not admitted");
    cache.publish(*first,task);check(bool(first->description),"common description not published");
    auto sibling=planned;sibling.id=91;sibling.partition_id=17;
    auto *again=cache.prepare(sibling,task.spec);
    check(again==first && again->description==task.broadcast_description,"same snapshot group rebuilt common description");
    auto dynamic=task;dynamic.spec.identity.task_id=91;dynamic.spec.identity.attempt_id=2;
    dynamic.broadcasts.clear();dynamic.broadcast_description.reset();dynamic.spec.inputs.assign(1,{});dynamic.files.assign(1,{});
    apply_shared_broadcast_description(dynamic,again->description);
    check(dynamic.spec.identity.task_id==91 && dynamic.spec.identity.attempt_id==2,"common input replaced dynamic identity");
    auto changed=planned;changed.native_variant=1;
    check(cache.prepare(changed,task.spec)!=first,"native variants shared without schema proof");
    changed=planned;changed.input_ports[0].exchange++;
    check(cache.prepare(changed,task.spec)!=first,"different exchanges shared description");
    changed=planned;changed.input_ports[0].kind=PartitionReadKind::PartitionPairs;
    check(!cache.prepare(changed,task.spec),"PartitionPairs entered ordinary Broadcast reuse");
    changed=planned;changed.inputs[0].range=ParquetReadRange{0,1};
    check(!cache.prepare(changed,task.spec),"ranged binding entered unsupported group");
    changed=planned;changed.inputs.resize(4097);
    check(!cache.prepare(changed,task.spec),"unbounded grouping work entered control turn");
    // Recompute creates a fresh factory. Old read lifetime cannot populate it.
    auto next=std::make_shared<SelectedTaskOutput>(*selected);next->local.identity.attempt_id=1;
    next->sources[0].fallback_key="replacement-backup";
    auto replacement=std::make_shared<const OutputTracker::InputSnapshot>(OutputTracker::InputSnapshot{{{7,0},next}});
    StageBroadcastDescriptions recomputed(budget,replacement);
    check(&recomputed.inputs()==replacement.get() && &cache.inputs()!=&recomputed.inputs(),
        "replacement factory did not retain its own shared selected snapshot");
    auto *fresh=recomputed.prepare(planned,task.spec);
    auto current=broadcast_task_value();current.broadcasts[0].blocks[0].producer.attempt_id=1;
    current.files[0].fallback_key="replacement-backup";current.broadcasts[0].version=broadcast_version(current,current.broadcasts[0]);
    recomputed.publish(*fresh,current);
    check(fresh->description!=first->description && current.broadcasts[0].version!=task.broadcasts[0].version,
        "DAG recompute reused old selected producer description");
    check(task.files[0].fallback_key=="backup","replacement mutated old snapshot request");
    // Last in-flight holder, rather than factory index lifetime, owns quota.
    Environment small("LEMO_MASTER_BROADCAST_DESCRIPTION_PER_QUERY_BYTES","100");
    auto tight=std::make_shared<BroadcastDescriptionBudget>();
    auto credit=tight->acquire(100);check(bool(credit),"quota fixture admission");
    check(!tight->acquire(1),"quota admitted beyond query bound");
    auto held=make_shared_broadcast_description(task,credit);credit.reset();
    check(!tight->acquire(1),"quota returned while descriptor still in flight");
    held.reset();check(bool(tight->acquire(100)),"last descriptor holder did not return quota");
    StageBroadcastDescriptions bypass(tight,snapshot);
    check(!bypass.prepare(planned,task.spec),"insufficient quota did not use full request path");
    {Environment off("LEMO_MASTER_BROADCAST_DESCRIPTION_PER_QUERY_BYTES","0");
        BroadcastDescriptionBudget disabled;check(!disabled.acquire(1),"zero quota did not disable optimization");}
}
