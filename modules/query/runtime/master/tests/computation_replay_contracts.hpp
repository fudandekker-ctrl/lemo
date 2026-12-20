void computation_replay_cases() {
    using Bytes=TaskReplayProof::Bytes;
    auto task=task_value(test::resource_query_fixture(), {});const auto wire=protobuf::definition_to_wire(*task.spec.computation_base);
    auto checked=protobuf::make_checked_task_definition(wire,task.spec.identity,task.registration);
    task.spec.computation_base=checked->computation();unsigned builds=0;
    const TaskReplayShare share=[&](const std::string &raw,bool quoted)->Bytes {
        ++builds;return std::make_shared<const std::string>(replay_bytes(raw,quoted));
    };
    const TaskReplayComputation prepared=[&](const auto &value,const auto &build) {
        return checked->replay_computation(value,build);
    };
    auto first=make_task_replay(task,share,{},prepared);
    check(builds==1 && first.flatten()==encode_remote_task(task),"computation cold canonical differs");
    auto sibling=task;sibling.spec.identity.task_id=8;sibling.spec.identity.attempt_id=3;
    sibling.spec.output_directory="/dynamic/quote\"slash\\";sibling.spec.result_port=0;
    const auto second=make_task_replay(sibling,share,{},prepared);
    check(builds==1 && second.flatten()==encode_remote_task(sibling) && !(first==second),
        "computation memo rebuilt common bytes or froze dynamic binding");
    check(make_task_replay(decode_remote_task(first.flatten()),share)==first,"computation memo changed saved encoding");
    auto other=task;other.spec.computation_base=protobuf::definition_from_wire(wire);
    const auto fallback=make_task_replay(other,share,{},prepared);
    check(fallback.pieces().size()==1 && fallback==first,"computation memo trusted another base identity");
    other=task;other.registration="replacement";
    check(make_task_replay(other,share,{},prepared).pieces().size()==1,"computation memo crossed registration");
    other=task;other.spec.identity.query_id="another-query";
    check(make_task_replay(other,share,{},prepared).pieces().size()==1,"computation memo crossed Query");
    other=task;++other.spec.identity.stage_id;
    check(make_task_replay(other,share,{},prepared).pieces().size()==1,"computation memo crossed Stage");
    auto changed=wire;changed.add_output_schema();
    check(checked->matches(wire) && !checked->matches(changed),"checked computation skipped exact wire comparison");
    auto cold=protobuf::make_checked_task_definition(wire,task.spec.identity,task.registration);
    auto cold_task=task;cold_task.spec.computation_base=cold->computation();
    std::promise<void> entered,resume;auto gate=resume.get_future().share();
    auto leader=std::async(std::launch::async,[&] {return cold->replay_computation(cold_task,[&] {
        entered.set_value();check(gate.wait_for(5s)==std::future_status::ready,"test release deadline expired");return std::make_shared<const std::string>("body");
    });});
    check(entered.get_future().wait_for(2s)==std::future_status::ready,"computation loader not started");
    auto follower=std::async(std::launch::async,[&] {return cold->replay_computation(cold_task,[]()->Bytes {
        throw std::runtime_error("duplicate computation loader");
    });});
    const bool ready=follower.wait_for(1s)==std::future_status::ready;resume.set_value();
    auto bytes=leader.get();auto refused=follower.get();check(ready && bytes && !refused,"computation loader blocked follower");
    std::weak_ptr<const std::string> weak=bytes;bytes.reset();check(weak.expired(),"computation memo pinned replay bytes");
    bool threw=false;try {cold->replay_computation(cold_task,[]()->Bytes {throw std::runtime_error("failure");});}
    catch(const std::runtime_error &){threw=true;}
    check(threw && cold->replay_computation(cold_task,[] {return std::make_shared<const std::string>("retry");}),
        "computation loader failure retained claim");
    Environment total("LEMO_WORKER_DEFINITION_CACHE_BYTES","1048576"),per_query("LEMO_WORKER_DEFINITION_CACHE_PER_QUERY_BYTES","1048576");
    using Cache=worker_detail::TaskMetadataCache<protobuf::CheckedTaskDefinition>;Cache cache;
    Cache::Key key{task.registration,"owner",task.spec.identity.query_id,"definition",task.spec.identity.stage_id};
    auto loading=cache.begin(key,1048576);check(bool(loading),"definition quota fixture refused");
    auto lease=loading->publish(checked);loading.reset();
    auto base=std::shared_ptr<const TaskComputationBase>(lease.base,lease.base->computation().get());
    cache.clear({},task.spec.identity.query_id);lease={};
    check(!cache.begin(key,1048576),"Task alias prematurely returned definition quota");
    base.reset();check(bool(cache.begin(key,1048576)),"Task alias failed to return definition quota");
}
