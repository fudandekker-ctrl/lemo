#include "lemo/common/wire_namespace.hpp"
#include "publication_cleanup_faults.hpp"

namespace lemo::worker_detail::publication_test {
Faults *faults=nullptr;
FaultScope::FaultScope(){faults=&value;}
FaultScope::~FaultScope(){faults=nullptr;}
void writer_finish() {
    if(faults && ++faults->finishes==faults->fail_finish)
        throw std::runtime_error("test second output finish failure");
}
}
namespace {
using namespace lemo;
using namespace lemo::test::worker_contracts;
using namespace lemo::worker_detail::publication_test;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
template<class Predicate> void until(Predicate predicate,const char *message) {
    const auto deadline=std::chrono::steady_clock::now()+5s;
    while(!predicate()) {
        require(std::chrono::steady_clock::now()<deadline,message);
        std::this_thread::sleep_for(5ms);
    }
}
RemoteTask task_for(const std::string &query,const fs::path &input,bool multiple=false) {
    const TableDefinition source({input},{{1,"k",{},false}});
    auto fragment=test::fixed_task_fragment(test::scan_query_fixture("cleanup_input",source),{{"cleanup_input",source}});
    const auto port=fragment.sources.at(0).port;
    RemoteTask task;task.registration="test-registration";task.spec.identity={query,1,0,0};
    if(multiple) {
        NativeTaskRegion region;
        region.nodes={{1,fragment,{{port,0,port,{}}},true},
            {2,fragment,{{port,1,0,{}}}},{3,fragment,{{port,1,0,{}}}}};
        region.outputs={{0,2},{1,3}};
        fragment=make_native_region_base(std::move(region),fragment.sources)->fragment();
    }
    task.spec.native_fragment=fragment;
    task.spec.input_ports={{port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    if(multiple)task.spec.output_ports.push_back({1,OutputLayout::Single,1,0,0});
    task.spec.inputs={{{},0,"file://"+input.string()}};task.files={RemoteFile{}};
    task.spec.output_directory="/network/output";
    return task;
}
std::string object(const RemoteTask &task,uint32_t port=0) {
    return remote_task_key(task.spec.identity)+output_suffix(port,0);
}
RemoteStatus finished(NetworkClient &client,const WorkerServer &worker,const RemoteTask &task) {
    RemoteStatus status;
    until([&] {status=client.status(worker.incarnation(),task.spec.identity);
        return terminal_task_status(status.state) && !client.capacity(worker.incarnation()).running;
    },"execution thread did not exit");
    return status;
}
void closed(NetworkClient &client,const WorkerServer &worker,const std::string &query) {
    until([&]{return client.close_query(worker.incarnation(),query);},"query cleanup did not finish");
}
void absent(const WorkerServer &worker,const std::string &key) {
    auto stub=wire::Transport::NewStub(grpc::CreateChannel(worker.endpoint().str(),grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+1s);
    wire::ArtifactRequest request;request.set_key(key);request.set_expected_bytes(0);
    auto reader=stub->Download(&context,request);wire::ArtifactChunk chunk;
    require(!reader->Read(&chunk),"unpublished output transferred bytes");
    require(reader->Finish().error_code()==grpc::StatusCode::NOT_FOUND,
        "artifact was present or transport failed for an unrelated reason");
}
void run_case(const fs::path &base,const fs::path &input,const std::string &mode,bool consolidated=false) {
    FaultScope scope;auto &fault=scope.value;
    auto task=task_for(mode,input,mode=="baseline" || mode=="finish-failure" || mode=="batch-conflict");
    if(consolidated)task.spec.output_ports.front()={0,OutputLayout::Hash,2,0,1};
    fault.key=remote_task_key(task.spec.identity);
    fault.candidate.enabled=mode=="baseline" || mode=="cancel" || mode=="batch-conflict";
    fault.inputs.enabled=mode!="baseline";
    fault.maintenance.enabled=mode=="cleanup" || mode=="input-retry" || mode=="cancel";
    fault.fail_inputs=mode=="cleanup" || mode=="input-retry";fault.fail_removal=fault.fail_inputs.load();
    if(mode=="finish-failure")fault.fail_finish=2;
    const auto root=base/mode;
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",base/(mode+"-producer"));
    producer.publish("selected",input);producer.start();
    // The unwind gate must intercept real private input cleanup. The
    // direct-read baseline must reach publication with no staging at all.
    if(fault.inputs.enabled) {
        const auto proof=fingerprint_local_file(input);
        task.spec.inputs={{"/network/input.parquet",proof.bytes}};
        task.files={{producer.endpoint(),"selected",proof.bytes,{},{},InputOrigin::ExchangeOutput}};
        task.input_sha256={{0,proof.sha256}};
    }
    std::atomic<unsigned> notifications{0};
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root);
    worker.set_cluster_registration("test-registration");
    worker.set_task_status_callback([&](const TaskStatusUpdate &){++notifications;});worker.start();
    ReleaseGate release{fault}; // Always unblock before Worker joins its threads.
    NetworkClient client(worker.endpoint(),1000);
    const auto folder=root/("session-"+worker.incarnation())/"tasks"/fault.key;
    client.submit(worker.incarnation(),task);
    if(fault.candidate.enabled) {
        fault.candidate.wait();
        require(fs::is_regular_file(folder/"output"/"manifest.txt"),"gate did not follow candidate rename");
        if(consolidated)require(fs::is_regular_file(folder/"output"/"port-0.data"),
            "candidate did not materialize the multi-bucket container");
        const auto status=client.status(worker.incarnation(),task.spec.identity);
        require(status.state=="running" && !status.result && client.capacity(worker.incarnation()).running==1,
            "candidate was exposed before publication");
        absent(worker,object(task));
        if(mode=="baseline") {
            require(fault.staging.expired() && !fs::exists(folder/"inputs"),
                "direct read acquired a private staging lease or directory");
        } else if(mode=="cancel") {
            require(!client.close_query(worker.incarnation(),mode),"close acknowledged active candidate execution");
            require(fs::exists(folder/"output"),"close deleted active candidate output");
        } else worker.publish(object(task,1),input); // Conflict in the second key of one atomic batch.
        fault.candidate.release();
    }
    if(mode=="finish-failure" || mode=="cancel" || mode=="batch-conflict") {
        fault.inputs.wait(); // Before the catch/exit and any maintenance revocation.
        absent(worker,object(task));
        require(client.capacity(worker.incarnation()).running==1,"failure released execution before unwind");
        if(mode=="batch-conflict") {
            const auto proof=fingerprint_local_file(input);std::string original;
            RpcClient(worker.endpoint(),1000).read_artifact(object(task,1),proof.bytes,
                [&](const char *bytes,size_t count){original.append(bytes,count);});
            require(fingerprint_bytes(original).sha256==proof.sha256,"failed batch changed the preexisting artifact");
        }
        if(mode=="finish-failure")require(fault.successful_finishes==1,"first output did not finish before second failed");
        fault.inputs.release();
    }
    if(mode=="cleanup" || mode=="unwind" || mode=="input-retry") {
        fault.inputs.wait();
        const auto status=client.status(worker.incarnation(),task.spec.identity);
        require(status.state=="succeeded" && status.result && status.executions==1 &&
            client.capacity(worker.incarnation()).running==1,"success bypassed the execution unwind boundary");
        client.submit(worker.incarnation(),task);
        require(client.status(worker.incarnation(),task.spec.identity).executions==1,"replay executed twice");
        auto next=task_for("later",input);
        bool busy=false;
        try {client.submit(worker.incarnation(),next);}catch(const WorkerBusy &){busy=true;}
        require(busy,"success admitted work before execution exit");
        const auto before=notifications.load();
        const auto notices=worker.task_status_updates("test-registration");
        require(notices.size()==1 && notices.front().state=="running","terminal notice preceded execution exit");
        if(mode=="unwind") {
            fault.inputs.release();
            require(finished(client,worker,task).state=="succeeded" && notifications.load()>before,
                "execution exit did not notify successful completion");
            const auto updates=worker.task_status_updates("test-registration");
            require(updates.size()==1 && updates.front().state=="succeeded" &&
                updates.front().sequence>notices.front().sequence,"terminal notice did not advance observation order");
            client.submit(worker.incarnation(),next);
            require(finished(client,worker,next).state=="succeeded","unwind did not wake admission");
            closed(client,worker,mode);closed(client,worker,"later");
            require(!fault.inputs.timed_out,"execution unwind gate timed out");
            std::cout<<"PASS publication cleanup "<<mode<<'\n';return;
        }
        if(mode=="cleanup")require(!client.close_query(worker.incarnation(),mode),"close acknowledged active successful execution");
        require(client.status(worker.incarnation(),task.spec.identity).state=="succeeded","close rewrote published success");
        fault.inputs.release();fault.maintenance.wait();
        require(!client.capacity(worker.incarnation()).running &&
            (mode=="cleanup"?notifications.load()==before:notifications.load()>before),
            "execution exit retained capacity or violated notification fencing");
        require(!fault.staging.expired(),"failed input deletion released its staging reservation");
        require(fs::exists(folder/"inputs") && (mode!="cleanup" || !client.close_query(worker.incarnation(),mode)),
            "slow deletion lost files or acknowledged cleanup");
        if(mode=="cleanup")absent(worker,object(task));
        else {
            std::string bytes;
            const auto output=status.result->outputs.at(0);
            RpcClient(worker.endpoint(),1000).read_artifact(object(task),output.bytes,
                [&](const char *data,size_t count){bytes.append(data,count);});
            require(bytes.size()==output.bytes,"failed input cleanup revoked successful output");
        }
        client.submit(worker.incarnation(),next);
        require(finished(client,worker,next).state=="succeeded","slow cleanup blocked another query execution");
        fault.maintenance.release();
        until([&]{return fault.removals.load()>=2;},"failed deletion was not retried");
        require(fs::exists(folder) && !fault.staging.expired() && (mode!="cleanup" || !client.close_query(worker.incarnation(),mode)),
            "deletion failure forgot files, quota or close responsibility");
        fault.fail_removal=false;
        if(mode=="input-retry") {
            until([&]{return fault.staging.expired() && !fs::exists(folder/"inputs");},"input retry did not reclaim quota");
            require(fs::exists(folder/"output"),"input retry deleted successful output");
            client.submit(worker.incarnation(),task);
            require(client.status(worker.incarnation(),task.spec.identity).executions==1,"cleanup discarded replay receipt");
        }
        closed(client,worker,mode);
        require(!fs::exists(folder) && fault.staging.expired(),"cleanup retry failed to reclaim directory/quota");
        closed(client,worker,"later");
    } else {
        if(mode=="cancel")fault.maintenance.wait(); // Keep the closed receipt until its terminal state is observed.
        const auto status=finished(client,worker,task);
        if(mode=="baseline") {
            require(status.state=="succeeded" && status.result && status.result->outputs.size()==2 && fault.finishes==2,
                "two-port baseline failed");
            for(uint32_t port=0;port<2;++port) {
                const auto &output=status.result->outputs.at(port);
                std::string data;
                RpcClient(worker.endpoint(),1000).read_artifact(object(task,port),output.bytes,
                    [&](const char *bytes,size_t count){data.append(bytes,count);});
                require(data.size()==output.bytes && output.rows==1,"baseline output incomplete");
                const auto downloaded=base/("download-"+std::to_string(port)+".parquet");
                {std::ofstream file(downloaded,std::ios::binary);file.write(data.data(),data.size());}
                DuckDBExecutor check((base/("check-"+std::to_string(port))).string());
                const auto actual="read_parquet("+sql_string(downloaded.string())+")";
                require(check.query("SELECT k FROM "+actual).rows==1 &&
                    check.query("SELECT k FROM "+actual+" WHERE k IS DISTINCT FROM 42").rows==0,
                    "baseline output changed its complete row bag");
            }
        } else {
            require(status.state==(mode=="cancel"?"cancelled":"failed") && !status.result,
                "publication failure/cancellation returned success or partial result");
            if(mode=="finish-failure")require(fault.finishes==2 && status.detail().find("test second output finish failure")!=std::string::npos,
                "test did not fail after the first output finished");
            absent(worker,object(task));
            if(consolidated)absent(worker,fault.key+output_suffix(0,1));
        }
        if(mode=="cancel")fault.maintenance.release();
        closed(client,worker,mode);
        require(!fs::exists(folder),"terminal query retained its candidate directory");
    }
    require(!fault.candidate.timed_out && !fault.inputs.timed_out && !fault.maintenance.timed_out,"fault gate timed out");
    std::cout<<"PASS publication cleanup "<<mode<<'\n';
}
}
int main() {
    const auto root=fs::temp_directory_path()/("lemo-publication-cleanup-"+std::to_string(getpid()));
    try {
        setenv("LEMO_WORKER_SLOTS","1",1);setenv("LEMO_WORKER_ENGINE_THREADS","1",1);
        setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1);
        setenv("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES","0",1);
        fs::create_directories(root);
        const auto input=root/"source.parquet";
        DuckDBExecutor executor((root/"spill").string());
        executor.query("COPY (SELECT 42::BIGINT k) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
        for(const auto &mode:{"baseline","unwind","finish-failure","cancel","batch-conflict","input-retry","cleanup"})run_case(root,input,mode);
        // Exercise failure after the first port and before publication on the
        // consolidated file path as well as the default direct layout.
        require(setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE","consolidated",1)==0,"cannot configure consolidated layout");
        const auto consolidated=root/"consolidated";
        fs::create_directories(consolidated);
        for(const auto &mode:{"finish-failure","cancel","batch-conflict"})run_case(consolidated,input,mode,true);
        fs::remove_all(root);return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
