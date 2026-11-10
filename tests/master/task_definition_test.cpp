#include "cspark/master/scheduler_backend.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/common/fingerprint.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "../native_resource_fixture.hpp"
#include "../../src/worker/task_definition_cache.hpp"
#include "../../src/protocol/worker_wire.hpp"
#include "../../src/transport/detail.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <algorithm>
#include <condition_variable>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>
#include "cspark/master/query_service.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/client/cluster.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/common/async_log.hpp"
#include <sstream>
#include "cspark/master/registry.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/executor/executor.hpp"
using namespace cspark;
using namespace std::chrono_literals;
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void await(F test){const auto end=std::chrono::steady_clock::now()+5s;
    while(!test()){check(std::chrono::steady_clock::now()<end,"definition fixture expired");std::this_thread::sleep_for(1ms);}}
struct Environment {
    std::string name,old;bool existed;
    Environment(std::string key,const char *value):name(std::move(key)),existed(std::getenv(name.c_str())!=nullptr){if(existed)old=std::getenv(name.c_str());setenv(name.c_str(),value,1);}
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
    std::atomic<unsigned> full{0},references{0},legacy{0};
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
        if(request->has_definition()){number=++full;std::unique_lock<std::mutex> lock(mutex);changed.wait(lock,[&]{return !held;});}
        else number=++references;
        reply->set_definition_id(request->definition_id());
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
std::unique_ptr<NetworkSchedulerBackend> backend(Peer &peer,bool enabled=true,uint32_t capability=1) {
    SchedulingWorker worker{peer.endpoint,"incarnation","registration",4};worker.task_protocol=WorkerInventory{}.task_protocol;worker.task_definition_protocol=capability;
    SchedulingHooks hooks;hooks.master_session="owner";hooks.discover=[worker]{return std::vector<SchedulingWorker>{worker};};hooks.valid=[](const auto &){return true;};
    auto value=std::make_unique<NetworkSchedulerBackend>(1000,hooks,enabled);value->initialize();return value;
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
    Environment total("CSPARK_TASK_DEFINITION_CACHE_BYTES","1024"),query("CSPARK_TASK_DEFINITION_QUERY_BYTES","1024");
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
    wrong=request;wrong.mutable_binding()->mutable_spec()->set_output_directory("/changed");
    check(!call(wrong,reply).ok(),"reference changed an accepted Attempt binding");
    restart=request;endpoint=worker.endpoint();incarnation=worker.incarnation();
    client.close_query(worker.incarnation(),task.spec.identity.query_id);check(!call(request,reply).ok(),"closed query regained definition");
    worker.set_cluster_registration("replacement");wrong=request;wrong.mutable_binding()->set_registration("replacement");wrong.mutable_binding()->mutable_spec()->mutable_identity()->set_query_id("new-query");
    check(call(wrong,reply).ok() && reply.missing(),"new registration inherited old definition");
    }
    WorkerServer replacement(endpoint,"127.0.0.1",root);replacement.start();replacement.set_cluster_registration("registration");
    check(replacement.incarnation()!=incarnation,"restart retained process incarnation");
    restart.set_incarnation(replacement.incarnation());
    auto stub=wire::Worker::NewStub(grpc::CreateChannel(replacement.endpoint().str(),grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+3s);wire::DefinitionTaskResponse reply;
    check(stub->SubmitDefinitionTask(&context,restart,&reply).ok() && reply.missing(),"same-address restart inherited definition cache");
}
void registered_recovery(const fs::path &root) {
    Environment files("CSPARK_SHUFFLE_OUTPUT_MEMORY_BYTES","0");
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
    auto plan=compile_native_query(test::resource_query_fixture(10000),{},2);bool removed=false;
    hooks.place_offers=[&](auto &offers,size_t start,const TaskIdentity &identity) {
        auto assigned=place(offers,start,identity);if(!assigned || removed || identity.attempt_id)return assigned;
        const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==identity.stage_id;});
        if(stage==plan.stages.end())return assigned;
        const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &task){return task.id==identity.task_id;});
        if(task==stage->tasks.end())return assigned;
        for(const auto &input:task->inputs)if(input.producer) {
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
    NetworkCoordinator query(root/"query",options,hooks,scheduler);const auto output=query.execute(plan);
    check(removed,"definition recovery did not inject a selected block loss");
    bool recovered=false;for(const auto &attempt:query.attempts())if(attempt.identity.attempt_id>0)recovered=true;
    check(recovered,"definition reuse bypassed FetchFailed/DAG recovery");
    DuckDBExecutor verifier((root/"verify").string());
    verifier.query("SELECT CASE WHEN count(*)=1 AND min(value)=42 THEN 1 ELSE error('definition recovery mismatch') END FROM read_parquet("+sql_string(output.string())+")");
}
void registered_query(const fs::path &root,bool enabled,bool capacity=true) {
    Environment tracing("CSPARK_QUERY_TRACE","1");Environment budget("CSPARK_TASK_DEFINITION_CACHE_BYTES",capacity?"67108864":"0");
    std::ostringstream trace;drain_logging();
    struct Capture {std::streambuf *old;explicit Capture(std::streambuf *value):old(std::clog.rdbuf(value)){}~Capture(){drain_logging();std::clog.rdbuf(old);}} capture(trace.rdbuf());
    uint64_t executions=0;
    {
        NetworkOptions options;options.task_definition_reuse=enabled;
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",options,5000,
            [](const NativeQuery &query,uint32_t partitions,const std::string &,const PlanningCheck &){return compile_native_query(query,{},partitions);});
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();WorkerRegistration registration(service.endpoint(),worker,50);
        ClusterClient client(service.endpoint(),3000);const auto id=client.submit_plan(4,"definition-reader",test::resource_query_fixture(10000),false);
        const auto until=std::chrono::steady_clock::now()+10s;
        for(;;){const auto status=client.wait_query(id,100);if(status.state=="succeeded")break;
            if(status.state=="failed")throw std::runtime_error("registered definition query: "+status.message);
            check(std::chrono::steady_clock::now()<until,"registered definition query expired");}
        executions=NetworkClient(worker.endpoint(),3000).stats().executions;client.release_query(id);
    }
    drain_logging();unsigned reused=0,complete=0;std::string line;std::istringstream lines(trace.str());
    while(std::getline(lines,line))if(line.find("\"side\":\"CLIENT\"")!=std::string::npos) {
        if(line.find("/cspark.wire.Worker/SubmitDefinitionTask")!=std::string::npos)++reused;
        if(line.find("/cspark.wire.Worker/SubmitTask\"")!=std::string::npos)++complete;
    }
    check(executions>1,"registered definition fixture did not execute multiple Tasks");
    if(enabled && capacity)check(reused>0 && reused+complete>=executions,"registered query did not use eligible definition submissions");
    else if(!enabled)check(!reused && complete>=executions,"disabled definition reuse skipped legacy submit");
    else check(reused>0 && reused+complete>=executions,"cache refusal prevented ordinary execution");
}
}
int main(){const auto root=fs::temp_directory_path()/("cspark-definition-"+std::to_string(getpid()));
    try{client_cases();cache_cases();worker_cases(root/"worker");registered_recovery(root/"recovery");registered_query(root/"on",true);registered_query(root/"off",false);registered_query(root/"uncached",true,false);fs::remove_all(root);std::cout<<"PASS Task definition reuse\n";return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}}
