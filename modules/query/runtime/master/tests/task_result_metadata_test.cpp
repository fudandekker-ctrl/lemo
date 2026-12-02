#include "lemo/common/environment.hpp"
#include "../src/query/table_attempt_observation.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/common/async_log.hpp"
#include <sstream>
#include "../../../../../tests/native_task_fragment_fixture.hpp"
#include "../../../../../tests/native_resource_fixture.hpp"
#include "../../../../cluster/worker/src/task_result_metadata.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <fstream>
#include <future>
#include <iostream>
#include <thread>
using namespace lemo;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void await(F predicate) {
    const auto until=std::chrono::steady_clock::now()+5s;
    while(!predicate()){check(std::chrono::steady_clock::now()<until,"metadata gate expired");std::this_thread::sleep_for(1ms);}
}
struct Environment {
    std::string name,previous;bool present;
    Environment(std::string key,const char *value):name(std::move(key)),present(lemo::get_environment(name.c_str())!=nullptr) {
        if(present)previous=lemo::get_environment(name.c_str());setenv(name.c_str(),value,1);
    }
    ~Environment(){if(present)setenv(name.c_str(),previous.c_str(),1);else unsetenv(name.c_str());}
};
class Peer final:public wire::Worker::Service {
public:
    enum Mode {Good,BadIdentity,BadHash,Blocked,Legacy};
    Mode mode;ResultManifest manifest{{"metadata-protocol",1,2,3},{{0,"/virtual/output",1,4}}};
    std::atomic<unsigned> entered{0},active{0};Endpoint endpoint;
    explicit Peer(Mode value):mode(value) {
        manifest.metrics.push_back({17, std::string(64, 'a'), true, {}, 0, {}});
        grpc::ServerBuilder builder;int port=0;builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(this);server=builder.BuildAndStart();check(bool(server),"metadata peer start");endpoint={"127.0.0.1",static_cast<uint16_t>(port)};
    }
    ~Peer(){server->Shutdown();server->Wait();}
    grpc::Status FetchTaskResult(grpc::ServerContext *context,const wire::TaskRequest *,wire::TaskResultMetadata *reply) override {
        ++entered;++active;struct Exit{std::atomic<unsigned> &value;~Exit(){--value;}} exit{active};
        if(mode==Blocked){while(!context->IsCancelled())std::this_thread::sleep_for(1ms);return grpc::Status::CANCELLED;}
        *reply=worker_detail::task_result_header(manifest);
        if(mode==Legacy){reply->Clear();reply->set_use_legacy(true);return grpc::Status::OK;}
        reply->set_observation_sequence(10);reply->add_sha256(std::string(64,'a'));
        if(mode==BadIdentity)reply->mutable_result()->mutable_identity()->set_attempt_id(99);
        if(mode==BadHash)reply->set_sha256(0,"bad");return grpc::Status::OK;
    }
private:std::unique_ptr<grpc::Server> server;
};
void protocol_cases() {
    for(const auto mode:{Peer::Good,Peer::BadIdentity,Peer::BadHash,Peer::Legacy}) {
        Peer peer(mode);bool rejected=false;
        std::optional<TaskResultMetadata> receipt;
        try {receipt=NetworkClient(peer.endpoint,3000).fetch_task_result("incarnation",peer.manifest.identity);}
        catch(const std::exception &){rejected=true;}
        if(!rejected) {
            check(receipt->use_legacy==(mode==Peer::Legacy),"metadata legacy marker changed");
            if(mode==Peer::Good)check(receipt->result && receipt->result->identity==peer.manifest.identity && receipt->sha256.size()==1 &&
                receipt->observation_sequence==10 && receipt->result->metrics.size()==1 &&
                receipt->result->metrics[0].zero && receipt->result->metrics[0].accumulator==17 &&
                receipt->result->metrics[0].definition==std::string(64,'a'),"metadata receipt changed");
        }
        check(rejected==(mode==Peer::BadIdentity || mode==Peer::BadHash) && peer.entered==1,"metadata classification or RPC count changed");
    }
    for(bool timeout:{false,true}) {
        Peer peer(Peer::Blocked);CancellationSource stop;
        auto call=std::async(std::launch::async,[&] {
            return NetworkClient(peer.endpoint,timeout?150:3000).fetch_task_result("incarnation",peer.manifest.identity,CancellationContext{}.with(stop.token()));
        });
        struct Stop{CancellationSource &source;~Stop(){source.cancel();}} cancel{stop};
        await([&]{return peer.entered==1;});if(!timeout)stop.cancel();
        check(call.wait_for(2s)==std::future_status::ready,"metadata cancellation/timeout did not drain");
        bool classified=false;try{call.get();}catch(const Cancelled &){classified=!timeout;}catch(const NetworkError &){classified=timeout;}
        await([&]{return !peer.active;});check(classified,"metadata cancellation/timeout category changed");
    }
    ResultManifest large{{"large-metadata",0,0,0},{}};
    for(unsigned i=0;i<10000;++i)large.outputs.push_back({i,fs::path("/virtual")/(std::to_string(i)+std::string(780,'x')),1,4});
    const auto manifest=protobuf::to_wire(large);wire::OutputMetadataResponse hashes;
    wire::TaskResultMetadata combined;*combined.mutable_result()=manifest;combined.set_observation_sequence(1);
    for(unsigned i=0;i<10000;++i){hashes.add_sha256(std::string(64,'a'));combined.add_sha256(std::string(64,'a'));}
    check(manifest.ByteSizeLong()<transport_detail::metadata_limit && hashes.ByteSizeLong()<transport_detail::metadata_limit &&
        combined.ByteSizeLong()>transport_detail::metadata_limit,"large envelope fixture lost split/combined boundary");
    const auto header=worker_detail::task_result_header(large);
    check(header.use_legacy() && !header.has_result() && header.ByteSizeLong()<32,"large metadata did not explicitly return bounded legacy fallback");
}
void table_observer_boundary() {
    RemoteTask request;request.spec.identity={"table-observer",0,0,0};
    request.spec.output_directory="/remote/output";
    request.spec.native_fragment=test::fixed_task_fragment(test::resource_query_fixture(2),{});
    request.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    request.spec.table_output=TableOutput{0,request.spec.native_fragment->output_schema};
    request=make_remote_task_snapshot(std::move(request));
    ResultManifest good{request.spec.identity,{{0,fs::path("/objects")/(remote_task_key(request.spec.identity)+output_suffix(0,0)),1,12}},true};
    unsigned calls=0;
    TableAttemptObserver observer=[&](const auto &,const auto &,const auto *,const auto &,int,const auto &){++calls;};
    for (unsigned mode=0;mode<7;++mode) {
        auto result=good;
        if(mode==1)++result.identity.attempt_id;
        if(mode==2)result.outputs.clear();
        if(mode==3)result.outputs.push_back(result.outputs.front());
        if(mode==4)result.outputs.front().path="/objects/foreign";
        if(mode==5)result.table_output=false;
        if(mode==6)result.outputs.front().port=99;
        calls=0;bool rejected=false;
        try {master_detail::observe_table_result(observer,request,{},result,3000,{});}
        catch(const std::exception &){rejected=true;}
        check(rejected==(mode!=0) && calls==(mode==0?1u:0u),"invalid table receipt reached durable observer");
    }
}
void real_worker(const fs::path &root) {
    Environment disk("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0");
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root);worker.start();
    NetworkClient client(worker.endpoint(),3000);const auto incarnation=worker.incarnation();
    check(client.inventory(incarnation).task_result_protocol==1,"Worker did not declare metadata capability");
    RemoteTask task;task.spec.identity={"metadata-worker",0,0,0};
    task.spec.native_fragment=test::fixed_task_fragment(test::resource_query_fixture(2),{});
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};task.spec.output_directory="/remote/output";
    client.submit(incarnation,task);RemoteStatus status;
    await([&]{status=client.status(incarnation,task.spec.identity);return terminal_task_status(status.state);});
    check(status.state=="succeeded" && status.result,"production Worker did not finish metadata fixture");
    const auto receipt=client.fetch_task_result(incarnation,task.spec.identity);
    check(receipt.result && encode_result_manifest(*receipt.result)==encode_result_manifest(*status.result) &&
        receipt.sha256==client.output_hashes(incarnation,*status.result) && receipt.observation_sequence>status.observation_sequence,
        "combined metadata differs from original validation path");
    bool rejected=false;try{client.fetch_task_result("stale",task.spec.identity);}catch(const NetworkError &){rejected=true;}
    check(rejected,"stale incarnation accepted metadata");
    const auto physical=read_result_manifest(root/("session-"+incarnation)/"tasks"/remote_task_key(task.spec.identity)/"output"/"manifest.txt");
    const auto path=physical.outputs.front().path,saved=fs::path(path.string()+".saved");
    check(fs::is_regular_file(path),"metadata fixture lost its ordinary file");fs::rename(path,saved);
    rejected=false;try{client.fetch_task_result(incarnation,task.spec.identity);}catch(const NetworkError &){rejected=true;}
    fs::rename(saved,path);check(rejected,"combined metadata skipped file existence check");
    CancellationSource stop;stop.cancel();rejected=false;
    try{client.fetch_task_result(incarnation,task.spec.identity,CancellationContext{}.with(stop.token()));}catch(const Cancelled &){rejected=true;}
    check(rejected,"cancel-before-admission accepted metadata");
    client.close_query(incarnation,task.spec.identity.query_id);rejected=false;
    try{client.fetch_task_result(incarnation,task.spec.identity);}catch(const NetworkError &){rejected=true;}
    check(rejected,"retired output returned a success receipt"); // WorkerServer destructor drains its owners.
}
void registered_path(const fs::path &root,bool enabled) {
    std::ostringstream trace;uint64_t executions=0;drain_logging();
    {
        struct Capture {
            std::streambuf *previous;
            explicit Capture(std::streambuf *buffer):previous(std::clog.rdbuf(buffer)){}
            ~Capture(){drain_logging();std::clog.rdbuf(previous);}
        } capture(trace.rdbuf());
        Environment tracing("LEMO_QUERY_TRACE_ENABLED","1");
        {
            NetworkOptions options;options.task_result_metadata=enabled;
            ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",options,5000,
                [](const NativeQuery &query,uint32_t partitions,const std::string &,const PlanningCheck &){return compile_native_query(query,{},partitions);});
            WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
            WorkerRegistration registration(service.endpoint(),worker,50);ClusterClient client(service.endpoint(),3000);
            const auto id=client.submit_plan(1,"metadata-reader",test::resource_query_fixture(),false);
            const auto until=std::chrono::steady_clock::now()+8s;
            for(;;) {
                const auto status=client.wait_query(id,100);
                if(status.state=="succeeded")break;
                if(status.state=="failed")throw std::runtime_error("registered metadata query: "+status.message);
                check(std::chrono::steady_clock::now()<until,"registered metadata query did not finish");
            }
            executions=NetworkClient(worker.endpoint(),3000).stats().executions;client.release_query(id);
        }
        drain_logging();
    }
    unsigned combined=0,status=0,metadata=0;std::istringstream lines(trace.str());std::string line;
    while(std::getline(lines,line))if(line.find("\"side\":\"CLIENT\"")!=std::string::npos) {
        if(line.find("/lemo.wire.Worker/FetchTaskResult")!=std::string::npos)++combined;
        if(line.find("/lemo.wire.Worker/TaskStatus\"")!=std::string::npos)++status;
        if(line.find("/lemo.wire.Worker/OutputMetadata")!=std::string::npos)++metadata;
    }
    check(executions>0,"registered metadata fixture did not execute production Tasks");
    if(enabled)check(combined==executions && !status && !metadata,"registered success did not use exactly one combined read per Task");
    else check(!combined && status==executions && metadata==executions,"disabled optimization skipped the original two-step path");
}

}
int main(){const auto root=fs::temp_directory_path()/("lemo-task-metadata-"+std::to_string(getpid()));
    try{fs::create_directories(root);protocol_cases();table_observer_boundary();real_worker(root/"worker");registered_path(root/"registered-on",true);registered_path(root/"registered-off",false);fs::remove_all(root);std::cout<<"PASS Task success metadata\n";return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}}
