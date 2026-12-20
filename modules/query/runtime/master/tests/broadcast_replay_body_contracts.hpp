void broadcast_replay_body_cases() {
    using Bytes=TaskReplayProof::Bytes;
    BroadcastObject golden;golden.id="a\"b";golden.version="v\\x";golden.port=3;
    golden.schema={{1,"v",{},false}};golden.blocks={{2,{"q",7,8,9},"inc",4,5}};
    const std::string old_body="\"a\\\"b\" \"v\\\\x\" 3 1\n1 \"v\" 0 0 0 0\n1\n2 \"q\" 7 8 9 \"inc\" 4 5\n";
    check(encode_broadcast_replay_body(golden,false)==old_body,"Remote9 body changed legacy bytes");
    check(encode_broadcast_replay_body(golden,true)==old_body+"0\n","Remote10/11 body lost zero empty count");
    auto task=make_remote_task_snapshot(broadcast_task_value());
    const auto describe=[](const RemoteTask &value) {
        auto partial=protobuf::definition_binding_to_wire(value);auto metadata=protobuf::take_broadcast_metadata(partial);
        return protobuf::make_checked_broadcast_metadata(*metadata,partial,value.spec.computation_base);
    };
    auto native=describe(task);
    const auto provider=[](const auto &description)->TaskReplayBody {
        return [description](const auto &value,size_t index,bool empty_counts,const auto &build) {
            return description->replay_body(value,index,empty_counts,build);
        };
    };
    Environment total("LEMO_WORKER_REPLAY_CACHE_BYTES","1048576"),query_limit("LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES","1048576");
    using Cache=worker_detail::TaskMetadataCache<std::string>;
    Cache pool("LEMO_WORKER_REPLAY_CACHE_BYTES","LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES");
    std::atomic<unsigned> body_builds{0};
    const TaskReplayShare share=[&](const std::string &raw,bool quoted)->Bytes {
        if(!quoted)++body_builds;
        Cache::Key key{task.registration,"canonical",task.spec.identity.query_id,fingerprint_bytes(raw).sha256,quoted?1u:0u};
        if(auto found=pool.find(key))return replay_matches(*found.base,raw,quoted)?found.base:nullptr;
        const auto encoded=replay_bytes(raw,quoted);auto load=pool.begin(key,encoded.size()+256);
        if(!load)return {};
        return load->publish(std::make_shared<const std::string>(encoded)).base;
    };
    auto prepared=provider(native);
    check(make_task_replay(task,{},prepared).flatten()==encode_remote_task(task) && body_builds==0,
        "disabled sharing prepared Broadcast body");
    const auto first=make_task_replay(task,share,prepared);
    const auto second=make_task_replay(task,share,prepared);
    check(body_builds==1 && first==second && first.flatten()==encode_remote_task(task),"resident body was formatted again");
    auto sibling=task;sibling.spec.identity.task_id=8;sibling.spec.identity.attempt_id=4;sibling.spec.result_port=0;
    const auto sibling_proof=make_task_replay(sibling,share,prepared);
    check(body_builds==1 && sibling_proof.flatten()==encode_remote_task(sibling) && !(sibling_proof==first),
        "prepared body froze Task/Attempt/result intent");
    auto moved=task;moved.files[0].fallback_key="moved-backup";
    check(make_task_replay(moved,share,prepared).flatten()==encode_remote_task(moved) &&
        !(make_task_replay(moved,share,prepared)==first) && body_builds==1,"prepared body froze dynamic locations");
    auto changed=task;changed.input_sha256[0]=std::string(64,'c');changed.broadcast_inputs=changed.input_sha256;
    changed.broadcasts[0].version=broadcast_version(changed,changed.broadcasts[0]);
    const auto refused=make_task_replay(changed,share,prepared);
    check(refused.pieces().size()==1 && refused.flatten()==encode_remote_task(changed) && !(refused==first),
        "prepared body trusted version/identity instead of exact object content");
    auto rebound=task;rebound.registration="other-registration";
    check(make_task_replay(rebound,share,prepared).pieces().size()==1,"prepared body crossed registration scope");
    const auto ordinary=make_task_replay(task,share);
    check(ordinary==first && ordinary.flatten()==encode_remote_task(task),"full and prepared request replay differ");
    check(make_task_replay(decode_remote_task(first.flatten()),share)==first,"old saved decoding changed replay");
    // Remote11 forces empty-count encoding even for this nonempty-only object.
    ScanKeyDomain domain;domain.target_port=task.broadcasts[0].port;domain.schema=task.broadcasts[0].schema;
    const auto &block=task.broadcasts[0].blocks[0];
    domain.blocks={{block.producer,block.incarnation,block.port,block.partition,task.files[0],task.input_sha256.at(0),false}};
    auto scan=task;scan.scan_keys={domain};const auto before=body_builds.load();
    const auto scan_proof=make_task_replay(scan,share,prepared);
    check(scan_proof.flatten().find("LEMO_REMOTE 11\n")==0 && scan_proof.flatten()==encode_remote_task(scan),
        "Remote11 reused incompatible Remote9 body");
    check(body_builds==before+1 && make_task_replay(scan,share,prepared)==scan_proof && body_builds==before+1,
        "encoding profiles were not independently memoized");
    // Preserve repeated producers, their routing indices and selected empty proof.
    auto repeated=task;repeated.spec.inputs.push_back(task.spec.inputs[0]);repeated.files.push_back(task.files[0]);
    repeated.input_sha256[1]=task.input_sha256.at(0);repeated.broadcast_inputs=repeated.input_sha256;
    repeated.spec.inputs.push_back({{},0,{},true});repeated.files.push_back({});repeated.spec.input_ports[0].inputs={0,1,2};
    auto proof=task.broadcasts[0].blocks[0];proof.input=1;repeated.broadcasts[0].blocks.push_back(proof);
    proof.input=2;proof.producer.task_id=9;repeated.broadcasts[0].empty_blocks.push_back(proof);
    repeated.broadcasts[0].version=broadcast_version(repeated,repeated.broadcasts[0]);
    const auto repeated_prepared=provider(describe(repeated));
    const auto repeated_proof=make_task_replay(repeated,share,repeated_prepared);
    check(repeated_proof.flatten().find("LEMO_REMOTE 10\n")==0 && repeated_proof.flatten()==encode_remote_task(repeated) &&
        make_task_replay(repeated,share)==repeated_proof,"Remote10 empty/repeated proof changed old bytes");
    // No control caller waits for the body loader, and exceptions release it.
    auto cold=describe(task);std::promise<void> entered,resume;auto gate=resume.get_future().share();
    auto leader=std::async(std::launch::async,[&] {return cold->replay_body(task,0,false,[&] {
        entered.set_value();check(gate.wait_for(5s)==std::future_status::ready,"test release deadline expired");return std::make_shared<const std::string>(old_body);
    });});
    check(entered.get_future().wait_for(2s)==std::future_status::ready,"body loader did not start");
    auto follower=std::async(std::launch::async,[&] {return cold->replay_body(task,0,false,[]()->Bytes {
        throw std::runtime_error("unexpected concurrent body build");
    });});
    const bool nonblocking=follower.wait_for(1s)==std::future_status::ready;resume.set_value();
    auto leader_bytes=leader.get();auto follower_bytes=follower.get();
    check(nonblocking && !follower_bytes && leader_bytes,"concurrent body preparation waited or duplicated loader");
    auto failed=describe(task);bool threw=false;
    try{failed->replay_body(task,0,false,[]()->Bytes {throw std::runtime_error("injected body failure");});}
    catch(const std::runtime_error &){threw=true;}
    check(threw && bool(failed->replay_body(task,0,false,[&] {return leader_bytes;})),"failed body loader stayed claimed");
    // Weak derived memo must not pin bytes or quota after index/receipt exit.
    {Environment small_total("LEMO_WORKER_REPLAY_CACHE_BYTES","1024"),small_query("LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES","1024");
        Cache lifetime("LEMO_WORKER_REPLAY_CACHE_BYTES","LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES");auto owner=describe(task);
        Cache::Key key{task.registration,"canonical",task.spec.identity.query_id,"body",0};unsigned builds=0;
        const auto build=[&]()->Bytes {++builds;auto loading=lifetime.begin(key,1024);if(!loading)return {};
            return loading->publish(std::make_shared<const std::string>(encode_broadcast_replay_body(task.broadcasts[0],false))).base;};
        auto bytes=owner->replay_body(task,0,false,build);check(bool(bytes),"lifetime body was refused");
        std::weak_ptr<const std::string> weak=bytes;TaskReplayProof retained(std::vector<Bytes>{bytes});bytes.reset();
        lifetime.clear({},task.spec.identity.query_id);
        check(!weak.expired() && !lifetime.begin(key,1024) && owner->replay_body(task,0,false,build) && builds==1,
            "Query index clear lost bytes or prematurely returned retained quota");
        retained=TaskReplayProof();check(weak.expired(),"native descriptor's derived memo pinned body/charge");
        bytes=owner->replay_body(task,0,false,build);check(bytes && builds==2,"evicted body was not regenerated");
        weak=bytes;lifetime.clear("replacement");bytes.reset();check(weak.expired(),"registration cleanup retained old bytes");
        check(bool(lifetime.begin(key,1024)),"final replay holder did not return original quota");
    }
}
