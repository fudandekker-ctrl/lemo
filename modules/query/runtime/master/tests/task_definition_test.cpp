#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/common/fingerprint.hpp"
#include "../../../../../tests/native_task_fragment_fixture.hpp"
#include "../../../../../tests/native_resource_fixture.hpp"
#include "../../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../cluster/worker/src/task_definition_cache.hpp"
#include "../../../../cluster/worker/src/archive_retry.hpp"
#include "lemo/transport/grpc.hpp"
#include "../../../../cluster/protocol/src/worker_wire.hpp"
#include "../../../../cluster/protocol/src/task_replay.hpp"
#include "../../../../foundation/transport/src/detail.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <algorithm>
#include <condition_variable>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>
#include "lemo/master/query_service.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/common/async_log.hpp"
#include <sstream>
#include "lemo/cluster/registry.hpp"
#include "lemo/master/fifo_queue.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/common/fingerprint.hpp"
#include "../src/query/broadcast_description.hpp"
#include "lemo/executor/executor.hpp"
using namespace lemo;
using namespace std::chrono_literals;
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void await(F test){const auto end=std::chrono::steady_clock::now()+5s;
    while(!test()){check(std::chrono::steady_clock::now()<end,"definition fixture expired");std::this_thread::sleep_for(1ms);}}
struct Environment {
    std::string name,old;bool existed;
    Environment(std::string key,const char *value):name(std::move(key)),existed(lemo::get_environment(name.c_str())!=nullptr){if(existed)old=lemo::get_environment(name.c_str());setenv(name.c_str(),value,1);}
    ~Environment(){if(existed)setenv(name.c_str(),old.c_str(),1);else unsetenv(name.c_str());}
};
RemoteTask task_value() {
    RemoteTask task;task.spec.identity={"definition-query",0,0,0};task.registration="registration";
    task.spec.native_fragment=test::fixed_task_fragment(test::resource_query_fixture(),{});
    task.spec.computation_base=make_task_computation_base(*task.spec.native_fragment);task.spec.native_fragment.reset();
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};task.spec.output_directory="/remote/output";return task;
}
struct Peer final:wire::Worker::Service {
    enum Mode {Normal,Uncached,Miss,UnknownBusy,UnknownMiss};Mode mode;
    Endpoint endpoint;std::unique_ptr<grpc::Server> server;
    std::atomic<unsigned> full{0},references{0},legacy{0},metadata_full{0},metadata_refs{0};
    bool metadata_miss=false,metadata_residency=true;
    std::mutex mutex;std::condition_variable changed;bool held=true;
    std::map<std::string,std::string> receipts;
    explicit Peer(Mode value):mode(value) {grpc::ServerBuilder builder;builder.SetMaxReceiveMessageSize(transport_detail::metadata_limit+1024);int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);builder.RegisterService(this);
        server=builder.BuildAndStart();check(bool(server),"definition peer startup");endpoint={"127.0.0.1",static_cast<uint16_t>(port)};}
    ~Peer(){open();server->Shutdown();server->Wait();}
    void open(){{std::lock_guard<std::mutex> lock(mutex);held=false;}changed.notify_all();}
    void remember(const TaskIdentity &identity,const std::string &definition) {
        std::lock_guard<std::mutex> lock(mutex);auto [it,inserted]=receipts.emplace(remote_task_key(identity),definition);
        check(inserted || it->second==definition,"peer received conflicting Attempt");
    }
    grpc::Status SubmitDefinitionTask(grpc::ServerContext *,const wire::DefinitionTaskRequest *request,wire::DefinitionTaskResponse *reply) override {
        unsigned number=0;
        if(!request->metadata_id().empty()) {if(request->has_metadata())++metadata_full;else ++metadata_refs;}
        if(request->has_definition()){number=++full;std::unique_lock<std::mutex> lock(mutex);changed.wait(lock,[&]{return !held;});}
        else number=++references;
        reply->set_definition_id(request->definition_id());reply->set_metadata_id(request->metadata_id());reply->set_metadata_resident(!request->metadata_id().empty() && metadata_residency);
        if(metadata_miss && !request->metadata_id().empty() && !request->has_metadata()){reply->set_missing(true);reply->set_resident(false);reply->set_metadata_resident(false);return grpc::Status::OK;}
        if((mode==Miss || (mode==UnknownMiss && number>1)) && !request->has_definition()){reply->set_missing(true);return grpc::Status::OK;}
        remember(protobuf::from_wire(request->binding().spec().identity()),request->definition_id());
        if(mode==UnknownMiss && !request->has_definition())return {grpc::StatusCode::UNAVAILABLE,"injected lost reference reply"};
        if(mode==UnknownBusy)return {number==1?grpc::StatusCode::UNAVAILABLE:grpc::StatusCode::RESOURCE_EXHAUSTED,"injected unknown then Busy"};
        reply->set_resident(mode!=Uncached);return grpc::Status::OK;
    }
    grpc::Status SubmitTask(grpc::ServerContext *,const wire::SubmitTaskRequest *request,wire::Ack *reply) override {
        ++legacy;if(mode==UnknownMiss)return {grpc::StatusCode::RESOURCE_EXHAUSTED,"injected fallback Busy"};const auto task=protobuf::from_wire(request->task());
        const auto base=task.spec.computation_base?task.spec.computation_base:make_task_computation_base(*task.spec.native_fragment);
        remember(task.spec.identity,protobuf::definition_id(protobuf::definition_to_wire(*base)));
        reply->set_state("accepted");return grpc::Status::OK;
    }
};
template<class PeerValue> std::unique_ptr<NetworkSchedulerBackend> backend(PeerValue &peer,bool enabled=true,uint32_t capability=1,uint32_t metadata=0) {
    SchedulingWorker worker{peer.endpoint,"incarnation","registration",4};worker.task_protocol=WorkerInventory{}.task_protocol;worker.task_definition_protocol=capability;worker.broadcast_metadata_protocol=metadata;
    SchedulingHooks hooks;hooks.master_session="owner";hooks.discover=[worker]{return std::vector<SchedulingWorker>{worker};};hooks.valid=[](const auto &){return true;};
    auto value=std::make_unique<NetworkSchedulerBackend>(1000,hooks,enabled);value->initialize();return value;
}
RemoteTask broadcast_task_value() {
    const Schema schema{{1,"value",{},false}};const TableDefinition table({"/fixture/input.parquet"},schema);
    auto task=task_value();task.spec.native_fragment=test::fixed_task_fragment(test::scan_query_fixture("metadata_input",table),{{"metadata_input",table}});
    task.spec.computation_base=make_task_computation_base(*task.spec.native_fragment);task.spec.native_fragment.reset();
    const auto &fragment=task.spec.computation_base->fragment();
    task.spec.inputs={{"/network/input-0.parquet",128}};task.spec.input_ports={{fragment.sources.at(0).port,{0}}};
    task.files={{{"127.0.0.1",1234},"selected",128,{"127.0.0.1",1235},"backup",InputOrigin::ExchangeOutput}};
    task.input_sha256={{0,std::string(64,'a')}};task.broadcast_inputs=task.input_sha256;
    BroadcastObject object;object.id=std::string(64,'b');object.port=fragment.sources[0].port;object.schema=schema;
    object.blocks={{0,{task.spec.identity.query_id,7,0,0},"producer-incarnation",0,0}};
    object.version=broadcast_version(task,object);task.broadcasts={object};task.broadcast_metadata_eligible=true;return task;
}
#include "submission_move_contracts.hpp"
#include "computation_replay_contracts.hpp"
#include "archive_retry_contracts.hpp"
#include "broadcast_description_contracts.hpp"
#include "native_broadcast_metadata_contracts.hpp"
#include "broadcast_replay_body_contracts.hpp"
void replay_cases() {
    using Bytes=TaskReplayProof::Bytes;
    const auto owned=[](std::string text){return std::make_shared<const std::string>(std::move(text));};
    const auto a=owned("ab"),b=owned("c"),c=owned("a"),d=owned("bc");
    check(TaskReplayProof({a,b})==TaskReplayProof({c,d}),"replay compared segment boundaries instead of bytes");
    check(!(TaskReplayProof({a,b})==TaskReplayProof({c,owned("bd")})),"replay missed differing equal-length bytes");
    check(TaskReplayProof({owned(""),a,b})==TaskReplayProof("abc"),"empty replay piece changed comparison");
    check(TaskReplayProof(std::string("a\0b",3))==TaskReplayProof({owned(std::string("a\0",2)),owned("b")}),"replay byte comparison truncated NUL");
    std::map<std::pair<std::string,bool>,Bytes> fragments;
    const auto share=[&](const std::string &raw,bool quoted) {
        auto key=std::make_pair(raw,quoted);auto &bytes=fragments[key];if(!bytes)bytes=owned(replay_bytes(raw,quoted));return bytes;
    };
    for(auto task:{task_value(),broadcast_task_value()}) {
        task.spec.output_directory="/replay/quote\"slash\\世界";
        const auto text=encode_remote_task(task);const auto first=make_task_replay(task,share),second=make_task_replay(task,share);
        check(first.flatten()==text && first==TaskReplayProof(text) && first==second,"replay differs from old canonical bytes/escaping");
        bool shared=false;for(const auto &left:first.pieces())for(const auto &right:second.pieces())if(left==right)shared=true;
        check(shared && first.pieces().size()>1,"replay did not share immutable common bytes");
        auto result=task;result.spec.result_port=0;
        const auto result_text=encode_remote_task(result);const auto result_proof=make_task_replay(result,share);
        check(result_proof.flatten()==result_text && result_proof.pieces().size()>1,"Task75 wrapper changed segmented canonical or lost sharing");
        check(!(result_proof==first),"replay ignored explicit result intent");
        check(make_task_replay(protobuf::definition_binding_from_wire(protobuf::definition_binding_to_wire(result),result.spec.computation_base),share)==result_proof,
            "Task75 full/reference replay mismatch");
        check(make_task_replay(decode_remote_task(result_text),share)==result_proof,"saved Task75 replay changed wrapper");
        auto restored=decode_remote_task(text);check(make_task_replay(restored,share)==first,"saved/legacy decode changed replay");
        const auto binding=protobuf::definition_binding_to_wire(task);auto decoded=protobuf::definition_binding_from_wire(binding,task.spec.computation_base);
        check(make_task_replay(decoded,share)==first,"full/reference reconstruction changed replay");
        auto changed=task;changed.log_context.request_id="different-log";changed.broadcast_metadata_eligible=!task.broadcast_metadata_eligible;
        check(make_task_replay(changed,share)==first,"advisory fields changed replay identity");
        changed=task;changed.spec.identity.attempt_id++;check(!(make_task_replay(changed,share)==first),"replay ignored Attempt");
        changed=task;changed.registration="other-registration";check(!(make_task_replay(changed,share)==first),"replay ignored registration");
        changed=task;changed.spec.output_directory="/different/output";check(!(make_task_replay(changed,share)==first),"replay ignored output binding");
        if(task.files.empty()) {
            auto query=test::resource_query_fixture();query.native_blocks[0].projections[0].expression=integer_expression(43);
            changed=task;changed.spec.computation_base=make_task_computation_base(test::fixed_task_fragment(query,{}));
            check(!(make_task_replay(changed,share)==first),"replay ignored computation changes");
        }
        if(!task.files.empty()) {
            changed=task;changed.input_sha256[0]=std::string(64,'c');changed.broadcast_inputs=changed.input_sha256;
            changed.broadcasts[0].version=broadcast_version(changed,changed.broadcasts[0]);
            check(!(make_task_replay(changed,share)==first),"replay ignored selected content changes");
            changed=task;changed.files[0].fallback_key="changed";check(!(make_task_replay(changed,share)==first),"replay ignored backup location");
            auto partial=binding;auto metadata=protobuf::take_broadcast_metadata(partial);protobuf::restore_broadcast_metadata(partial,*metadata);
            check(make_task_replay(protobuf::definition_binding_from_wire(partial,task.spec.computation_base),share)==first,"metadata reference differs from complete replay");
            changed=task;changed.broadcasts[0].version=std::string(64,'c');bool rejected=false;
            try{(void)make_task_replay(changed,share);}catch(const std::exception &){rejected=true;}
            check(rejected,"replay skipped complete Broadcast validation");
        }
        const auto refused=make_task_replay(task,[](const auto &,bool)->Bytes{return {};});
        check(refused.pieces().size()==1 && refused==first && make_task_replay(task,{})==first,"refused/disabled sharing changed old fallback");
        task.spec.computation_base.reset();task.spec.native_fragment=decoded.spec.computation_base->fragment();
        check(make_task_replay(task,share)==first,"standalone fragment fallback changed replay");
    }
    auto huge=task_value();huge.spec.output_directory="/"+std::string(2*1024*1024,'x');
    const auto flat=encode_remote_task(huge);check(make_task_replay(huge,share).flatten()==flat && make_task_replay(huge,{})==TaskReplayProof(flat),"large legal request narrowed replay domain");
    const std::string raw="a\"\\b";const auto escaped=replay_bytes(raw,true);
    check(replay_matches(escaped,raw,true) && !replay_matches(escaped,"other",true),"shared candidate trusted digest instead of actual escaped bytes");
    // The real private cache algorithm must retain byte charges after indexes
    // disappear, without retaining computation graphs or caller buffers.
    Environment total("LEMO_WORKER_REPLAY_CACHE_BYTES","1024"),query("LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES","1024");
    worker_detail::TaskMetadataCache<std::string> cache("LEMO_WORKER_REPLAY_CACHE_BYTES","LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES");
    worker_detail::TaskMetadataCache<std::string>::Key key{"registration","canonical","query","digest",1};
    auto loading=cache.begin(key,1024);check(bool(loading),"replay cache rejected available quota");auto lease=loading->publish(owned(escaped));
    TaskReplayProof retained(std::vector<Bytes>{lease.base});lease={};loading.reset();cache.clear({},"query");
    check(retained.flatten()==escaped && !cache.find(key) && !cache.begin(key,1024),"eviction invalidated replay or returned retained quota");
    retained=TaskReplayProof();loading=cache.begin(key,1024);check(bool(loading),"last replay holder did not return quota");
    cache.clear("replacement");check(!loading->publish(owned(escaped)),"late replay loader survived registration replacement");
}

void result_binding_cases() {
    auto task=task_value();task.spec.result_port=0;
    check(protobuf::from_wire(protobuf::to_wire(task)).spec.result_port==task.spec.result_port,
        "full request lost final result port");
    auto binding=protobuf::definition_binding_to_wire(task);
    check(protobuf::definition_binding_from_wire(binding,task.spec.computation_base).spec.result_port==task.spec.result_port,
        "definition reference lost final result port");
    task.spec.result_port.reset();
    check(!protobuf::definition_binding_from_wire(protobuf::definition_binding_to_wire(task),task.spec.computation_base).spec.result_port,
        "definition reference turned Shuffle output into final result");
    task=broadcast_task_value();task.spec.result_port=0;
    binding=protobuf::definition_binding_to_wire(task);
    auto metadata=protobuf::take_broadcast_metadata(binding);
    check(bool(metadata) && binding.spec().has_result_port(),"Broadcast extraction removed final result binding");
    protobuf::restore_broadcast_metadata(binding,*metadata);
    check(protobuf::definition_binding_from_wire(binding,task.spec.computation_base).spec.result_port==task.spec.result_port,
        "Broadcast restoration lost final result port");
}
void metadata_codec_cases() {
    auto task=broadcast_task_value();const auto original=protobuf::definition_binding_to_wire(task);auto binding=original;
    auto metadata=protobuf::take_broadcast_metadata(binding);check(bool(metadata),"missing Broadcast metadata");
    check(binding.broadcasts_size()==0 && !binding.files(0).ByteSizeLong() && !binding.spec().inputs(0).ByteSizeLong(),"Broadcast fields remained inline");
    protobuf::restore_broadcast_metadata(binding,*metadata);check(binding.SerializeAsString()==original.SerializeAsString(),"metadata did not reconstruct original wire binding");
    const auto id=protobuf::broadcast_metadata_id(*metadata);task.files[0].fallback_key="new-backup";
    check(broadcast_version(task,task.broadcasts[0])==task.broadcasts[0].version,"location changed content version");
    auto changed=protobuf::definition_binding_to_wire(task);auto updated=protobuf::take_broadcast_metadata(changed);
    check(id!=protobuf::broadcast_metadata_id(*updated),"metadata identity ignored fallback location");
    const auto rejects=[&](const auto &value,wire::RemoteTask partial) {bool rejected=false;try{protobuf::restore_broadcast_metadata(partial,value);}catch(const std::exception &){rejected=true;}check(rejected,"bad metadata binding accepted");};
    auto partial=original;protobuf::take_broadcast_metadata(partial);
    auto bad=*metadata;bad.mutable_fields()->mutable_spec()->mutable_input_ports(0)->set_port(999);rejects(bad,partial);
    bad=*metadata;bad.add_indices(0);rejects(bad,partial);
    bad=*metadata;bad.mutable_fields()->set_registration("another");rejects(bad,partial);
    auto ambiguous=partial;*ambiguous.mutable_files(0)=original.files(0);rejects(*metadata,ambiguous);
    task=broadcast_task_value();task.spec.inputs.push_back(task.spec.inputs[0]);task.files.push_back(task.files[0]);
    task.spec.input_ports[0].inputs.push_back(1);task.input_sha256[1]=task.input_sha256[0];task.broadcast_inputs=task.input_sha256;
    auto duplicate=task.broadcasts[0].blocks[0];duplicate.input=1;task.broadcasts[0].blocks.push_back(duplicate);
    task.broadcasts[0].version=broadcast_version(task,task.broadcasts[0]);auto wire=protobuf::definition_binding_to_wire(task);auto repeated=protobuf::take_broadcast_metadata(wire);
    protobuf::restore_broadcast_metadata(wire,*repeated);check(wire.broadcasts(0).blocks_size()==2,"metadata deduplicated occurrences");
    task=broadcast_task_value();task.spec.inputs[0]={};task.spec.inputs[0].empty=true;task.files[0]={};task.input_sha256.clear();task.broadcast_inputs.clear();
    task.broadcasts[0].empty_blocks=task.broadcasts[0].blocks;task.broadcasts[0].blocks.clear();task.broadcasts[0].version=broadcast_version(task,task.broadcasts[0]);
    wire=protobuf::definition_binding_to_wire(task);auto empty=protobuf::take_broadcast_metadata(wire);protobuf::restore_broadcast_metadata(wire,*empty);
    (void)protobuf::definition_binding_from_wire(wire,task.spec.computation_base);check(wire.broadcasts(0).empty_blocks_size()==1,"metadata lost typed empty proof");
}
void shared_metadata_cases() {
    auto task=make_remote_task_snapshot(broadcast_task_value());
    auto lease=std::make_shared<int>(1);std::weak_ptr<int> held=lease;
    auto description=make_shared_broadcast_description(task,lease);lease.reset();
    check(description && description->covers(0) && !description->covers(1) && description->bytes()>0,"shared description missing domain");
    auto binding=protobuf::definition_binding_to_wire(task);auto metadata=protobuf::take_broadcast_metadata(binding);
    check(protobuf::shared_broadcast_metadata(*description).SerializeAsString()==metadata->SerializeAsString() &&
        protobuf::shared_broadcast_metadata_id(*description)==protobuf::broadcast_metadata_id(*metadata),"shared encoding differs from full request");
    auto next=task;next.spec.identity.task_id++;next.spec.identity.attempt_id++;
    next.spec.inputs[0]={};next.files[0]={};next.input_sha256.clear();next.broadcast_inputs.clear();next.broadcasts.clear();
    apply_shared_broadcast_description(next,description);
    auto stripped=protobuf::shared_broadcast_binding_to_wire(next);protobuf::restore_broadcast_metadata(stripped,*metadata);
    check(stripped.SerializeAsString()==protobuf::definition_binding_to_wire(next).SerializeAsString(),"shared binding lost dynamic identity");
    const auto rejects=[&](RemoteTask bad) {bool rejected=false;try{(void)protobuf::shared_broadcast_binding_to_wire(bad);}catch(const std::invalid_argument &){rejected=true;}check(rejected,"changed shared binding accepted");};
    auto bad=next;bad.files[0].fallback_key="another";rejects(bad);
    bad=next;bad.spec.identity.query_id="another";rejects(bad);
    bad=next;bad.spec.identity.stage_id++;rejects(bad);
    bad=next;bad.input_sha256[0]=std::string(64,'c');rejects(bad);
    bad=next;bad.broadcasts[0].version=std::string(64,'d');rejects(bad);
    bad=next;bad.broadcasts[0].blocks[0].producer.attempt_id++;rejects(bad);
    bad=next;bad.spec.input_ports[0].inputs.clear();rejects(bad);
    // A location revision retains content version but receives a new encoding identity.
    auto moved=task;moved.files[0].fallback_key="new-location";
    auto revised=make_shared_broadcast_description(moved);
    check(moved.broadcasts[0].version==task.broadcasts[0].version &&
        protobuf::shared_broadcast_metadata_id(*revised)!=protobuf::shared_broadcast_metadata_id(*description),"location revision reused stale metadata");
    description.reset();check(!held.expired(),"in-flight binding released shared quota");
    next.broadcast_description.reset();bad.broadcast_description.reset();check(held.expired(),"retired binding retained shared quota");
}
void metadata_client_cases() {
    const auto shared_task=[] {auto task=broadcast_task_value();task.broadcast_description=make_shared_broadcast_description(task);return task;};
    {Peer peer(Peer::UnknownBusy);peer.open();auto sender=backend(peer,true,1,1);auto task=shared_task();
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==2,"metadata retry erased unknown admission");}
    {Peer peer(Peer::Normal);auto sender=backend(peer,true,1,1);auto task=shared_task();
        auto leader=sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{});await([&]{return peer.full==1;});
        task.spec.identity.task_id=1;auto expires=std::chrono::steady_clock::now()+30ms;
        auto waiter=sender->submission_until(0,expires)(task,[]{return std::make_shared<int>(1);},[]{});
        check(sender->submission_wait_deadline(task.spec.identity)==expires,"metadata waiter lost original deadline");
        std::this_thread::sleep_until(expires);sender->expire_submission_waiter(task.spec.identity);
        check(waiter.wait_for(0ms)==std::future_status::ready && waiter.get()==1,"metadata waiter did not expire independently");
        task.spec.identity.task_id=2;auto cancelled=sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{});
        sender->cancel_submission_waiters({0});check(cancelled.wait_for(0ms)==std::future_status::ready && cancelled.get()==1,"metadata cancellation did not wake waiter");
        peer.open();check(leader.get()==0 && peer.metadata_full==1 && !peer.metadata_refs,"cancelled metadata waiter sent RPC");}

    {Peer peer(Peer::Normal);auto sender=backend(peer,true,1,1);auto task=shared_task();std::vector<std::future<int>> replies;
        for(unsigned i=0;i<4;++i){task.spec.identity.task_id=i;replies.push_back(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}));}
        await([&]{return peer.full==1;});check(peer.metadata_full==1 && peer.metadata_refs==0,"Broadcast cold submissions were not coalesced");peer.open();
        for(auto &reply:replies)check(reply.get()==0,"Broadcast coalesced submit failed");
        check(peer.metadata_full==1 && peer.metadata_refs==3 && peer.legacy==0,"Broadcast metadata was resent after residency");}
    for(bool capable:{false,true}) {Peer peer(Peer::Normal);peer.open();auto sender=backend(peer,true,1,capable?1:0);peer.metadata_miss=capable;auto task=shared_task();
        for(unsigned i=0;i<2;++i){task.spec.identity.task_id=i;check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0,"Broadcast compatibility/replay failed");}
        if(capable)check(peer.metadata_refs==1 && peer.legacy==1 && peer.receipts.size()==2,"Broadcast miss did not replay same Attempt once");
        else check(!peer.metadata_full && !peer.metadata_refs && !peer.legacy,"old Worker received metadata protocol");}
    {Peer peer(Peer::Normal);peer.open();peer.metadata_residency=false;auto sender=backend(peer,true,1,1);auto task=shared_task();
        for(unsigned i=0;i<2;++i){task.spec.identity.task_id=i;check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0,"uncached Broadcast submit failed");}
        check(peer.metadata_full==1 && peer.legacy==1 && !peer.metadata_refs,"cache refusal did not choose complete path");}
    {Peer peer(Peer::Normal);peer.open();auto sender=backend(peer,true,1,1);auto task=shared_task();
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0,"Broadcast install failed");
        task.spec.identity.task_id++;task.files[0].fallback_key="replacement";task.broadcast_description=make_shared_broadcast_description(task);
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0 && peer.metadata_full==2,"new location reused old descriptor");}
}

size_t envelope_for_size(const RemoteTask &task) {
    wire::DefinitionTaskRequest request;request.set_incarnation("incarnation");request.set_owner(std::string(32,'a'));
    *request.mutable_definition()=protobuf::definition_to_wire(*task.spec.computation_base);
    request.set_definition_id(protobuf::definition_id(request.definition()));*request.mutable_binding()=protobuf::definition_binding_to_wire(task);
    return request.ByteSizeLong();
}
void client_cases() {
    for(const auto mode:{Peer::Normal,Peer::Uncached}) {
        Peer peer(mode);auto sender=backend(peer);auto task=task_value();std::vector<std::future<int>> replies;
        for(unsigned i=0;i<4;++i){task.spec.identity.task_id=i;replies.push_back(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}));}
        await([&]{return peer.full==1;});check(!peer.references && !peer.legacy,"cold submissions did not coalesce");peer.open();
        for(auto &reply:replies)check(reply.get()==0,"coalesced submission failed");
        check(peer.full==1 && peer.references==(mode==Peer::Normal?3u:0u) && peer.legacy==(mode==Peer::Uncached?3u:0u) && peer.receipts.size()==4,"definition route counts changed");
    }
    for(bool old:{false,true}) {
        Peer peer(Peer::Normal);peer.open();auto sender=backend(peer,old,old?0:1);auto task=task_value();
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0 && peer.legacy==1 && !peer.full,"off/legacy did not use complete request");
    }
    {Peer peer(Peer::Miss);peer.open();auto sender=backend(peer);auto task=task_value();
        for(unsigned i=0;i<2;++i){task.spec.identity.task_id=i;check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0,"definition miss failed full replay");}
        check(peer.full==1 && peer.references==1 && peer.legacy==1 && peer.receipts.size()==2,"miss changed Task identity or duplicated admission");}
    {Peer peer(Peer::UnknownBusy);peer.open();auto sender=backend(peer);auto task=task_value();
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==2 && peer.full==2 && !peer.legacy && peer.receipts.size()==1,"Busy erased earlier unknown submission");}
    {Peer peer(Peer::Normal);auto sender=backend(peer);auto task=task_value();std::atomic<bool> accepting{true};std::vector<std::future<int>> replies;
        for(unsigned i=0;i<4;++i){task.spec.identity.task_id=i;replies.push_back(sender->submit_async(0,task,[&]() -> std::shared_ptr<void> {return accepting?std::make_shared<int>(1):nullptr;},[]{}));}
        await([&]{return peer.full==1;});accepting=false;sender->cancel_submission_waiters();
        for(size_t i=1;i<replies.size();++i)check(replies[i].wait_for(0s)==std::future_status::ready,"cancelled definition waiters did not finish immediately");peer.open();check(replies[0].get()==0,"accepted leader changed outcome");
        for(size_t i=1;i<replies.size();++i)check(replies[i].get()==1,"cancelled waiter sent after gate closure");
        check(peer.full==1 && !peer.references && !peer.legacy,"cancelled waiters escaped original admission gate");}
    {Peer peer(Peer::UnknownMiss);peer.open();auto sender=backend(peer);auto task=task_value();
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0,"unknown/miss setup failed");task.spec.identity.task_id=1;
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==2 && peer.references==2 && peer.legacy==1 && peer.receipts.size()==2,
            "miss/full fallback erased an earlier unknown reference admission");}
    {Peer peer(Peer::Normal);auto sender=backend(peer);auto task=task_value();
        auto send=sender->submission_until(0,std::chrono::steady_clock::now()+100ms);
        auto first=send(task,[]{return std::make_shared<int>(1);},[]{});task.spec.identity.task_id=1;
        auto second=send(task,[]{return std::make_shared<int>(1);},[]{});
        check(first.wait_for(1s)==std::future_status::ready && first.get()==2 && second.wait_for(1s)==std::future_status::ready && second.get()==1,
            "definition wait restarted the original admission deadline");peer.open();}

    {Peer peer(Peer::Normal);auto sender=backend(peer);auto task=task_value();
        auto leader=sender->submission_until(0,std::chrono::steady_clock::now()+1500ms)(task,[]{return std::make_shared<int>(1);},[]{});
        task.spec.identity.task_id=1;const auto until=std::chrono::steady_clock::now()+50ms;
        auto follower=sender->submission_until(0,until)(task,[]{return std::make_shared<int>(1);},[]{});
        const auto wake=sender->submission_wait_deadline(task.spec.identity);
        check(wake && *wake==until,"short waiter did not expose its own scheduler deadline");
        std::this_thread::sleep_until(*wake);sender->expire_submission_waiter(task.spec.identity);
        check(follower.wait_for(0s)==std::future_status::ready && follower.get()==1 && leader.wait_for(0s)!=std::future_status::ready && !peer.references && !peer.legacy,
            "short waiter stayed behind long leader or cancelled unrelated work");peer.open();check(leader.get()==0,"expiring follower changed leader result");}

    {Peer peer(Peer::Normal);peer.open();auto sender=backend(peer);auto task=task_value();
        task.log_context.request_id=std::string(transport_detail::metadata_limit,'x');
        wire::SubmitTaskRequest complete;complete.set_incarnation("incarnation");
        for(unsigned i=0;i<3;++i){*complete.mutable_task()=protobuf::to_wire(task);
            const auto delta=int64_t(transport_detail::metadata_limit)-int64_t(complete.ByteSizeLong());
            task.log_context.request_id.resize(static_cast<size_t>(int64_t(task.log_context.request_id.size())+delta),'x');}
        *complete.mutable_task()=protobuf::to_wire(task);
        auto proposed=envelope_for_size(task);
        check(complete.ByteSizeLong()<=transport_detail::metadata_limit && proposed>transport_detail::metadata_limit,"oversize envelope fixture lost full-request boundary");
        check(sender->submit_async(0,task,[]{return std::make_shared<int>(1);},[]{}).get()==0 && peer.legacy==1 && !peer.full,
            "oversized definition envelope narrowed complete-request compatibility");}

}
void cache_cases() {
    {
        Environment total("LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES","1024");Environment query("LEMO_WORKER_BROADCAST_METADATA_CACHE_PER_QUERY_BYTES","1024");
        worker_detail::TaskMetadataCache<wire::BroadcastInputMetadata> metadata("LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES","LEMO_WORKER_BROADCAST_METADATA_CACHE_PER_QUERY_BYTES");
        worker_detail::TaskMetadataCache<wire::BroadcastInputMetadata>::Key key{"registration","owner","query","id",0};
        auto load=metadata.begin(key,1024);check(bool(load) && !metadata.begin(key,1024),"metadata admitted duplicate loader");
        auto lease=load->publish(std::make_shared<const wire::BroadcastInputMetadata>());load.reset();metadata.clear({},"query");
        check(!metadata.find(key) && !metadata.begin(key,1024),"metadata eviction returned borrowed credit");lease={};load=metadata.begin(key,1024);
        check(bool(load),"metadata last holder did not release credit");metadata.clear("other-registration");
        check(!load->publish(std::make_shared<const wire::BroadcastInputMetadata>()),"retired metadata loader republished");
    }

    Environment total("LEMO_WORKER_DEFINITION_CACHE_BYTES","1024"),query("LEMO_WORKER_DEFINITION_CACHE_PER_QUERY_BYTES","1024");
    worker_detail::TaskDefinitionCache cache;auto task=task_value();worker_detail::TaskDefinitionCache::Key key{"registration","owner","query","definition",0};
    auto load=cache.begin(key,1024);check(bool(load) && !cache.begin(key,1024),"cache admitted duplicate loaders");
    auto lease=load->publish(task.spec.computation_base);check(bool(lease),"cache failed publish");load.reset();check(bool(lease.base),"cache publication absent");
    cache.clear({},"query");check(!cache.find(key).base && !cache.begin(key,1024),"eviction returned credit while Task held definition");
    lease={};load=cache.begin(key,1024);check(bool(load),"definition release leaked credit");
    cache.clear({},"query");check(!load->publish(task.spec.computation_base),"late loader resurrected closed index");load.reset();
    check(bool(cache.begin(key,1024)),"abandoned loader leaked credit");
    std::weak_ptr<const TaskComputationBase> released;
    {
        worker_detail::TaskDefinitionCache temporary;
        auto base=make_task_computation_base(task.spec.computation_base->fragment());released=base;
        auto entry=temporary.begin(key,1024);check(bool(entry) && entry->publish(std::move(base)),"destructor fixture publish");
    }
    check(released.expired(),"cache destruction retained a State/Charge ownership cycle");
}
wire::DefinitionTaskRequest envelope(const RemoteTask &task,const std::string &incarnation,bool full=true) {
    wire::DefinitionTaskRequest request;request.set_incarnation(incarnation);request.set_owner("owner");
    const auto definition=protobuf::definition_to_wire(*task.spec.computation_base);
    request.set_definition_id(protobuf::definition_id(definition));
    *request.mutable_binding()=protobuf::definition_binding_to_wire(task);if(full)*request.mutable_definition()=definition;return request;
}
void metadata_worker_cases(const fs::path &root,bool capacity) {
    fs::create_directories(root);DuckDBExecutor db((root/"db").string());const auto file=root/"data.parquet";
    db.query("COPY (SELECT 42::BIGINT value) TO "+sql_string(file.string())+" (FORMAT PARQUET)");const auto proof=fingerprint_local_file(file);
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",root/"producer");producer.publish("selected",file);producer.start();
    Environment limit("LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES",capacity?"67108864":"0");
    Endpoint address;wire::DefinitionTaskRequest saved;
    {
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();worker.set_cluster_registration("registration");address=worker.endpoint();
        auto stub=wire::Worker::NewStub(grpc::CreateChannel(address.str(),grpc::InsecureChannelCredentials()));
        auto call=[&](const wire::DefinitionTaskRequest &request,wire::DefinitionTaskResponse &reply){grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+3s);return stub->SubmitDefinitionTask(&context,request,&reply);};
        auto task=broadcast_task_value();task.files[0]={producer.endpoint(),"selected",proof.bytes,{},{},InputOrigin::ExchangeOutput};task.spec.inputs[0].bytes=proof.bytes;
        task.input_sha256[0]=proof.sha256;task.broadcast_inputs=task.input_sha256;task.broadcasts[0].blocks[0].incarnation=producer.incarnation();task.broadcasts[0].version=broadcast_version(task,task.broadcasts[0]);
        auto request=envelope(task,worker.incarnation());auto metadata=protobuf::take_broadcast_metadata(*request.mutable_binding());
        request.set_metadata_id(protobuf::broadcast_metadata_id(*metadata));*request.mutable_metadata()=*metadata;wire::DefinitionTaskResponse reply;
        check(call(request,reply).ok() && reply.metadata_resident()==capacity && !reply.missing(),"real Worker metadata inline/capacity mismatch");
        NetworkClient client(address,3000);await([&]{return terminal_task_status(client.status(worker.incarnation(),task.spec.identity).state);});
        const auto status=client.status(worker.incarnation(),task.spec.identity);check(status.state=="succeeded" && status.result,"real Broadcast input did not execute");
        const auto fetched=root/"result.parquet";client.download(status.result->outputs[0].path.filename().string(),status.result->outputs[0].bytes,fetched);
        db.query("SELECT CASE WHEN count(*)=1 AND min(value)=42 THEN 1 ELSE error('metadata result mismatch') END FROM read_parquet("+sql_string(fetched.string())+")");
        request.clear_definition();request.clear_metadata();saved=request;
        reply.Clear();check(call(request,reply).ok() && reply.missing()!=capacity,"real Worker reference/miss mismatch");
        client.submit(worker.incarnation(),task);check(client.stats().executions==1,"metadata/full canonical replay duplicated execution");
        if(capacity) {
            auto cancelled=task.spec.identity;cancelled.task_id=17;
            (void)client.cancel(worker.incarnation(),cancelled);
            auto cancelled_request=request;
            *cancelled_request.mutable_binding()->mutable_spec()->mutable_identity()=protobuf::to_wire(cancelled);
            wire::DefinitionTaskResponse cancelled_reply;
            check(call(cancelled_request,cancelled_reply).ok() && !cancelled_reply.missing(),"cancelled native reference was not acknowledged");
            check(client.status(worker.incarnation(),cancelled).state=="cancelled" && client.stats().executions==1,
                "native metadata bypassed pre-cancelled Attempt admission");
            auto invalid=request;invalid.set_owner("cold-owner");invalid.set_metadata_id("invalid");check(!call(invalid,reply).ok(),"cold definition miss hid malformed metadata identity");
            auto corrupt=request;*corrupt.mutable_metadata()=*metadata;
            corrupt.mutable_metadata()->mutable_fields()->mutable_broadcasts(0)->set_version(std::string(64,'f'));
            corrupt.set_metadata_id(protobuf::broadcast_metadata_id(corrupt.metadata()));
            check(!call(corrupt,reply).ok(),"semantic metadata corruption accepted");
            corrupt.clear_metadata();reply.Clear();check(call(corrupt,reply).ok() && reply.missing(),"invalid metadata was published before full validation");
            auto wrong=request;wrong.set_owner("other-owner");reply.Clear();check(call(wrong,reply).ok() && reply.missing(),"metadata escaped owner identity");
            wrong=envelope(task,worker.incarnation());*wrong.mutable_metadata()=*metadata;wrong.set_metadata_id(std::string(64,'f'));
            check(!call(wrong,reply).ok(),"Worker accepted bad metadata digest");
            wrong=request;*wrong.mutable_binding()->mutable_files(0)=protobuf::to_wire(task.files[0]);check(!call(wrong,reply).ok(),"Worker accepted conflicting inline/reference fields");
        }
        worker.set_cluster_registration("next-registration");auto replaced=request;replaced.mutable_binding()->set_registration("next-registration");reply.Clear();
        await([&]{return client.inventory(worker.incarnation()).registration_ready;});
        reply.Clear();check(call(replaced,reply).ok() && reply.missing(),"registration replacement reused old references after cleanup");
        replaced.mutable_binding()->mutable_spec()->mutable_identity()->set_query_id("replacement-query");reply.Clear();
        check(call(replaced,reply).ok() && reply.missing(),"new registration inherited reference indexes");
        worker.set_cluster_registration("registration");
        await([&]{return client.close_query(worker.incarnation(),task.spec.identity.query_id);});
        check(!call(request,reply).ok(),"closed query reinstalled metadata");
    }
    WorkerServer restarted(address,"127.0.0.1",root/"worker");restarted.start();restarted.set_cluster_registration("registration");
    auto stub=wire::Worker::NewStub(grpc::CreateChannel(address.str(),grpc::InsecureChannelCredentials()));wire::DefinitionTaskResponse reply;
    {grpc::ClientContext context;check(!stub->SubmitDefinitionTask(&context,saved,&reply).ok(),"restart accepted stale incarnation");}
    saved.set_incarnation(restarted.incarnation());
    {grpc::ClientContext context;check(stub->SubmitDefinitionTask(&context,saved,&reply).ok() && reply.missing(),"restart inherited metadata references");}
}
NativeQuery broadcast_query_value() {
    auto query=test::resource_query_fixture(1000,true);query.native_blocks.push_back(test::resource_query_fixture(100).native_blocks[0]);
    NativeQueryBlock result;result.inputs={{0,1,"data",query.native_blocks[0].output_schema},{0,2,"build",query.native_blocks[1].output_schema}};
    result.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
        {0,1,2,NativeJoinKind::Inner,comparison_expression("=",bind_column(1,"data",result.inputs[0].schema,"value"),bind_column(2,"build",result.inputs[1].schema,"value"))}};
    result.join_root=3;result.projections={{"value",bind_column(1,"data",result.inputs[0].schema,"value")}};result.output_schema=result.inputs[0].schema;
    query.native_blocks.push_back(std::move(result));query.native_root=3;return query;
}

void worker_cases(const fs::path &root) {
    wire::DefinitionTaskRequest restart;Endpoint endpoint;std::string incarnation;
    {
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root);worker.start();worker.set_cluster_registration("registration");
    auto channel=grpc::CreateChannel(worker.endpoint().str(),grpc::InsecureChannelCredentials());auto stub=wire::Worker::NewStub(channel);
    auto call=[&](const wire::DefinitionTaskRequest &request,wire::DefinitionTaskResponse &reply){grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+3s);return stub->SubmitDefinitionTask(&context,request,&reply);};
    auto task=task_value();auto request=envelope(task,worker.incarnation());wire::DefinitionTaskResponse reply;
    check(call(request,reply).ok() && reply.resident() && !reply.missing(),"real Worker failed inline definition");
    NetworkClient client(worker.endpoint(),3000);await([&]{return terminal_task_status(client.status(worker.incarnation(),task.spec.identity).state);});
    request=envelope(task,worker.incarnation(),false);check(call(request,reply).ok() && !reply.missing() && client.stats().executions==1,"reference replay duplicated execution");
    auto wrong=request;wrong.set_owner("other-owner");check(call(wrong,reply).ok() && reply.missing(),"definition escaped owner namespace");
    wrong=request;wrong.set_incarnation("old");check(!call(wrong,reply).ok(),"stale incarnation borrowed definition");
    wrong=envelope(task,worker.incarnation());wrong.set_definition_id(std::string(64,'a'));check(!call(wrong,reply).ok(),"bad fingerprint accepted");
    wrong=request;wrong.mutable_binding()->mutable_spec()->mutable_native_fragment();check(!call(wrong,reply).ok(),"ambiguous binding accepted");
    // Full legacy replay must preserve the same canonical receipt across formats.
    client.submit(worker.incarnation(),task);check(client.stats().executions==1,"full fallback changed Attempt canonical identity");
    auto reverse=task;reverse.spec.identity.task_id=1;client.submit(worker.incarnation(),reverse);
    await([&]{return terminal_task_status(client.status(worker.incarnation(),reverse.spec.identity).state);});
    auto reversed=envelope(reverse,worker.incarnation());check(call(reversed,reply).ok(),"legacy-first inline replay changed identity");
    reversed.clear_definition();check(call(reversed,reply).ok() && !reply.missing() && client.stats().executions==2,"legacy-first reference replay duplicated execution");

    wrong=request;wrong.mutable_binding()->mutable_spec()->set_output_directory("/changed");
    check(!call(wrong,reply).ok(),"reference changed an accepted Attempt binding");
    restart=request;endpoint=worker.endpoint();incarnation=worker.incarnation();
    client.close_query(worker.incarnation(),task.spec.identity.query_id);check(!call(request,reply).ok(),"closed query regained definition");
    worker.set_cluster_registration("replacement");await([&]{return client.inventory(worker.incarnation()).registration_ready;});wrong=request;wrong.mutable_binding()->set_registration("replacement");wrong.mutable_binding()->mutable_spec()->mutable_identity()->set_query_id("new-query");
    check(call(wrong,reply).ok() && reply.missing(),"new registration inherited old definition");
    }
    WorkerServer replacement(endpoint,"127.0.0.1",root);replacement.start();replacement.set_cluster_registration("registration");
    check(replacement.incarnation()!=incarnation,"restart retained process incarnation");
    restart.set_incarnation(replacement.incarnation());
    auto stub=wire::Worker::NewStub(grpc::CreateChannel(replacement.endpoint().str(),grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+3s);wire::DefinitionTaskResponse reply;
    check(stub->SubmitDefinitionTask(&context,restart,&reply).ok() && reply.missing(),"same-address restart inherited definition cache");
}
void registered_recovery(const fs::path &root,bool broadcast=false) {
    Environment files("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0");
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();worker.set_cluster_registration("");
    NetworkClient client(worker.endpoint(),1000);const auto incarnation=worker.incarnation();
    ClusterRegistry registry(3600000,1000);
    const auto worker_id=worker.worker_id();const auto registration=registry.register_worker(worker_id,incarnation,worker.endpoint());
    check(registry.members().front().worker.task_definition_protocol==0,"uninstalled registration enabled definition references");
    worker.set_cluster_registration(registration);registry.heartbeat(worker_id,incarnation,registration);
    check(registry.scheduling().discover().front().task_definition_protocol==1,"installed registration did not enable definition references");
    FifoTaskQueue fifo;auto ticket=fifo.admit("definition-recovery");auto hooks=fifo.scheduling(ticket,registry.scheduling());auto place=hooks.place_offers;
    // This in-process fixture installs membership explicitly and has no push
    // notification sender. Select polling in the view without changing raw
    // incarnation capabilities used by Registry heartbeat validation.
    auto snapshot=hooks.membership_snapshot;
    hooks.membership_snapshot=[snapshot](uint64_t &revision) {
        auto value=snapshot(revision);if(value)for(auto &item:*value)item.worker.task_status_updates=false;return value;
    };
    auto discover=hooks.discover;hooks.discover=[discover] {auto value=discover();for(auto &item:value)item.task_status_updates=false;return value;};
    NativePlanningOptions planning;planning.join_strategy=JoinStrategy::BroadcastRight;
    auto plan=compile_native_query(broadcast?broadcast_query_value():test::resource_query_fixture(10000),{},2,planning);bool removed=false;
    if(broadcast)check(std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return std::any_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task){return std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Broadcast;});});}),"recovery fixture lacks Broadcast");
    hooks.place_offers=[&](auto &offers,size_t start,const TaskIdentity &identity) {
        auto assigned=place(offers,start,identity);if(!assigned || removed || identity.attempt_id)return assigned;
        const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==identity.stage_id;});
        if(stage==plan.stages.end())return assigned;
        const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &task){return task.id==identity.task_id;});
        if(task==stage->tasks.end())return assigned;
        for(const auto &input:task->inputs)if(input.producer) {
            if(broadcast) {bool selected=false;const auto index=static_cast<uint32_t>(&input-task->inputs.data());
                for(const auto &port:task->input_ports)if(port.kind==PartitionReadKind::Broadcast && std::find(port.inputs.begin(),port.inputs.end(),index)!=port.inputs.end())selected=true;
                if(!selected)continue;
            }
            const auto &producer=*input.producer;TaskIdentity upstream{identity.query_id,producer.stage_id,producer.task_id,0};
            const auto path=root/"worker"/("session-"+incarnation)/"tasks"/remote_task_key(upstream)/"output"/"manifest.txt";
            if(!fs::exists(path))continue;
            const auto manifest=read_result_manifest(path);
            for(const auto &output:manifest.outputs)if(output.port==producer.port && output.partition==producer.partition && output.bytes && fs::is_regular_file(output.path)) {
                check(fs::remove(output.path),"definition recovery did not delete selected producer output");removed=true;break;
            }
            if(removed)break;
        }
        return assigned;
    };
    auto scheduler=std::make_shared<TaskSchedulerImpl>();NetworkOptions options;options.rpc_timeout_ms=1000;
    test::MetadataCoordinator query(root/"query",options,hooks,scheduler);const auto output=query.execute(plan);
    check(removed,"definition recovery did not inject a selected block loss");
    bool recovered=false;for(const auto &attempt:query.attempts())if(attempt.identity.attempt_id>0)recovered=true;
    check(recovered,"definition reuse bypassed FetchFailed/DAG recovery");
    DuckDBExecutor verifier((root/"verify").string());
    verifier.query("SELECT CASE WHEN count(*)=1 AND min(value)=42 THEN 1 ELSE error('definition recovery mismatch') END FROM read_parquet("+sql_string(output.string())+")");
}
ExecutionPlan legacy_broadcast_plan(const NativeQuery &query, uint32_t partitions) {
    NativePlanningOptions planning;
    planning.join_strategy = JoinStrategy::BroadcastRight;
    auto plan = compile_native_query(query, {}, partitions, planning);
    const PlanShuffleDomains domains(plan);
    for (auto &stage : plan.stages) for (auto &task : stage.tasks) {
        std::vector<std::vector<uint32_t>> indices(task.inputs.size());
        std::vector<PlanInput> inputs;
        for (size_t i = 0; i < task.inputs.size(); ++i) {
            const auto &input = task.inputs[i];
            const auto append = [&](PlanInput value) {
                indices[i].push_back(static_cast<uint32_t>(inputs.size()));
                inputs.push_back(std::move(value));
            };
            if (!input.shuffle) {
                append(input);
                continue;
            }
            domains.for_each_block(input, [&](const ProducerPartition &producer) {
                auto value = input;
                value.producer = producer;
                value.shuffle.reset();
                append(std::move(value));
            });
        }
        for (auto &port : task.input_ports) {
            std::vector<uint32_t> remapped;
            for (auto index : port.inputs)
                remapped.insert(remapped.end(), indices.at(index).begin(), indices.at(index).end());
            port.inputs = std::move(remapped);
        }
        task.inputs = std::move(inputs);
    }
    validate_plan(plan);
    return plan;
}
void registered_query(const fs::path &root,bool enabled,bool capacity=true,bool metadata=true) {
    Environment tracing("LEMO_QUERY_TRACE_ENABLED","1");Environment budget("LEMO_WORKER_DEFINITION_CACHE_BYTES",capacity?"67108864":"0");
    std::ostringstream trace;drain_logging();
    struct Capture {std::streambuf *old;explicit Capture(std::streambuf *value):old(std::clog.rdbuf(value)){}~Capture(){drain_logging();std::clog.rdbuf(old);}} capture(trace.rdbuf());
    uint64_t executions=0;
    {
        NetworkOptions options;options.task_definition_reuse=enabled;options.broadcast_metadata_reuse=metadata;
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",options,5000,
            [](const NativeQuery &query,uint32_t partitions,const std::string &,const PlanningCheck &){
                return legacy_broadcast_plan(query, partitions);
            });
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();WorkerRegistration registration(service.endpoint(),worker,50);
        ClusterClient client(service.endpoint(),3000);const auto id=client.submit_plan(4,"definition-reader",broadcast_query_value(),false);
        const auto until=std::chrono::steady_clock::now()+10s;
        for(;;){const auto status=client.wait_query(id,100);if(status.state=="succeeded")break;
            if(status.state=="failed")throw std::runtime_error("registered definition query: "+status.message);
            check(std::chrono::steady_clock::now()<until,"registered definition query expired");}
        executions=NetworkClient(worker.endpoint(),3000).stats().executions;client.release_query(id);
    }
    drain_logging();unsigned reused=0,complete=0,metadata_calls=0;std::string line;std::istringstream lines(trace.str());
    while(std::getline(lines,line)) {if(line.find("broadcast_metadata_submission")!=std::string::npos)++metadata_calls;
    if(line.find("\"side\":\"CLIENT\"")!=std::string::npos) {
        if(line.find("/cspark.wire.Worker/SubmitDefinitionTask")!=std::string::npos)++reused;
        if(line.find("/cspark.wire.Worker/SubmitTask\"")!=std::string::npos)++complete;
    }}
    check(executions>1,"registered definition fixture did not execute multiple Tasks");
    if(enabled && metadata)check(metadata_calls>0,"registered Broadcast query did not use metadata protocol");
    else check(!metadata_calls,"disabled/refused metadata unexpectedly used references");
    if(enabled && capacity)check(reused>0 && reused+complete>=executions,"registered query did not use eligible definition submissions");
    else if(!enabled)check(!reused && complete>=executions,"disabled definition reuse skipped legacy submit");
    else check(reused>0 && reused+complete>=executions,"cache refusal prevented ordinary execution");
}
}
int main(){const auto root=fs::temp_directory_path()/("lemo-definition-"+std::to_string(getpid()));
    try{submission_move_cases();computation_replay_cases();archive_retry_cases();result_binding_cases();replay_cases();metadata_codec_cases();shared_metadata_cases();master_broadcast_description_cases();native_broadcast_metadata_cases();broadcast_replay_body_cases();metadata_client_cases();client_cases();cache_cases();metadata_worker_cases(root/"metadata-worker",true);metadata_worker_cases(root/"metadata-zero",false);worker_cases(root/"worker");{Environment off("LEMO_WORKER_REPLAY_CACHE_BYTES","0");worker_cases(root/"replay-off");metadata_worker_cases(root/"replay-off-broadcast",true);}registered_recovery(root/"recovery");registered_recovery(root/"broadcast-recovery",true);registered_query(root/"on",true);registered_query(root/"off",false);registered_query(root/"uncached",true,false);registered_query(root/"metadata-off",true,true,false);fs::remove_all(root);std::cout<<"PASS Task definition reuse\n";return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}}
