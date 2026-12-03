#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "../../../../../tests/remote_result_fixture.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/rpc_fixture.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/native_planning/query.hpp"
#include "../../../../../tests/native_query_fixture.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/worker.hpp"
#include "../../../../cluster/worker/src/result_store.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/protocol/query_status.hpp"
#include "lemo/protocol/result_batch.hpp"
#include "../../../../../tests/worker_commands_fixture.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <grpcpp/grpcpp.h>
#include <condition_variable>
#include <algorithm>
#include <functional>
#include <mutex>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <fstream>
#include <future>
#include <fcntl.h>
#include <sys/stat.h>
#include <map>
#include <sstream>
#include <thread>
#include <unistd.h>
using namespace lemo;
using lemo::test::read_remote_result;
namespace fs=std::filesystem;
void check(bool ok,const char *message){if(!ok)throw std::runtime_error(message);}
std::string quote(const std::string &s){std::ostringstream out;out<<std::quoted(s);return out.str();}
// QueryStatus contention is an observation failure, not an execution failure.
// Retry only that idempotent observation within the fixture's existing budget.
class ConsumptionClient : public FixtureClient {
public:
    using FixtureClient::FixtureClient;
    std::string service(const std::string &text) {
        const bool observation = text.rfind("LEMO_CLUSTER 1 query_status ",0)==0;
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms_);
        for (;;) {
            try { return FixtureClient::service(text); }
            catch (const WorkerBusy &) {
                if (!observation || std::chrono::steady_clock::now()>=deadline) throw;
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
    }
};
// Deterministic Worker-side gates: status holds before result selection;
// close_query holds after Coordinator publication/failure but before service
// handoff. No test hooks or sleeps are added to the production master.
enum class TerminalRace { CancelFirst, PublishFirst, FailFirst, ExpireAfterPublish, WorkerCancelled };
class TerminalWorker {
    // Faults remain local to this host. Lease/file/cursor state uses the same
    // production owners as WorkerServer instead of an incomplete protocol mock.
    class Fixture final : public WorkerFixture {
    public:
        explicit Fixture(TerminalWorker &owner)
            : WorkerFixture(owner.server_,[&owner](uint8_t command,const std::string &payload) {
                return owner.handle(command,payload);
            }),owner_(owner) {}
        grpc::ServerUnaryReactor *ReadResult(grpc::CallbackServerContext *context,
            const wire::ReadResultRequest *request,wire::FetchBatchResponse *response) override {
            return owner_.server_.dispatch(context,[this,request,response] {
                check(owner_.results_ && request->incarnation()==owner_.incarnation(),"invalid result reader session");
                check(request->ByteSizeLong()<=1024*1024 && wire_text::valid_key(request->key()) &&
                    wire_text::valid_key(request->cursor_id()),"invalid result reader identity");
                const auto descriptor=protobuf::from_wire(request->descriptor_());
                check(descriptor.token==request->key(),"result reader token mismatch");
                std::shared_ptr<ResultCursor> cursor;
                try {
                    cursor=owner_.results_->reader(request->key(),request->cursor_id(),descriptor,
                        request->descriptor_().SerializeAsString(),request->sequence());
                } catch(const worker_detail::ResultLeaseUnavailable &error) {
                    throw RpcStatusError({grpc::StatusCode::NOT_FOUND,error.what()});
                }
                response->set_sequence(request->sequence());
                if(!cursor) {
                    response->mutable_error()->set_sqlstate("54000");
                    response->mutable_error()->set_message("Worker result reader capacity exhausted");return;
                }
                owner_.read_gate();
                try {*response->mutable_batch()=*cursor->fetch_batch_shared(request->sequence());}
                catch(const ResultFetchError &error) {
                    response->mutable_error()->set_sqlstate(error.sqlstate);response->mutable_error()->set_message(error.what());
                } catch(const Cancelled &error) {
                    response->mutable_error()->set_sqlstate("57014");response->mutable_error()->set_message(error.what());
                }
            },RpcDispatch::Control);
        }
        grpc::ServerUnaryReactor *CloseResult(grpc::CallbackServerContext *context,
            const wire::CloseWorkerResultRequest *request,wire::Ack *response) override {
            return owner_.server_.dispatch(context,[this,request,response] {
                check(owner_.results_ && request->incarnation()==owner_.incarnation() &&
                    wire_text::valid_key(request->key()) && wire_text::valid_key(request->cursor_id()),"invalid result close identity");
                owner_.results_->close_reader(request->key(),request->cursor_id());response->set_state("closed");
            },RpcDispatch::Lifecycle);
        }
    private:
        TerminalWorker &owner_;
    };
    struct Source final : worker_detail::ResultSource {
        TerminalWorker &owner;
        TaskIdentity identity;
        Source(TerminalWorker &worker,const ResultManifest &manifest) : owner(worker),identity(manifest.identity) {
            block={worker.file_,0,manifest.outputs.at(0).bytes,false,{}};
            log_context=std::make_shared<LogContext>();
        }
        // The immutable fixture input outlives all requests and is never removed
        // by task cleanup. ResultStore still creates its independent retained link.
        void check_cancelled() const override {}
        bool valid_locked() const override {return owner.result_ && owner.result_->identity==identity;}
    };
public:
    TerminalWorker(const fs::path &root, fs::path file, TerminalRace race, bool retention_fault=false, bool permanent_retention=false)
        : file_(std::move(file)), race_(race), retention_fault_(retention_fault), permanent_retention_(permanent_retention), server_({"127.0.0.1",0},"127.0.0.1",root) {
        if(retention_fault_) {
            WorkerResourceConfig config;config.slots=1;config.threads=1;config.memory_bytes=64000000;
            node_=std::make_unique<WorkerNode>(root/"engine",config);
            fs::create_directories(root/"results");
            results_=std::make_unique<worker_detail::ResultStore>(root/"results",mutex_,cleanup_mutex_,stopping_,server_,
                [this](const fs::path &path,const ResultDescriptor &descriptor,uint64_t bytes,const std::string &digest) {
                    return node_->open_result(path.string(),descriptor,bytes,digest);
                },
                [](const std::string &key,const std::string &phase,const std::string &detail,const LogContext &) {
                    std::cerr<<key<<' '<<phase<<": "<<detail<<'\n';
                });
        }
        fixture_=std::make_unique<Fixture>(*this);
        server_.start();
    }
    ~TerminalWorker() { release_read();release();release_renewal();fixture_.reset();stopping_.store(true); }
    Endpoint endpoint() const { return server_.endpoint(); }
    std::string incarnation() const { return server_.incarnation(); }
    bool was_submitted() {std::lock_guard<std::mutex> lock(mutex_);return bool(result_);}
    unsigned inventory_calls() const {return inventory_calls_.load();}
    unsigned submissions() {std::lock_guard<std::mutex> lock(mutex_);return submissions_;}
    void wait_for_gate(const std::function<void()> &keep_alive) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(4);
        std::unique_lock<std::mutex> lock(mutex_);
        while(!entered_) {
            lock.unlock();keep_alive();lock.lock();
            check(std::chrono::steady_clock::now()<deadline,"terminal Worker gate deadline");
            wake_.wait_until(lock,std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(50)),
                [&]{return entered_;});
        }
    }
    void release() {
        std::lock_guard<std::mutex> lock(mutex_);released_=true;wake_.notify_all();
    }
    void block_read() {std::lock_guard<std::mutex> lock(mutex_);read_blocked_=true;read_entered_=false;}
    void wait_for_read() {
        std::unique_lock<std::mutex> lock(mutex_);
        check(wake_.wait_for(lock,std::chrono::seconds(4),[&]{return read_entered_;}),"read did not reach gate");
    }
    void release_read() {std::lock_guard<std::mutex> lock(mutex_);read_blocked_=false;wake_.notify_all();}
    void read_gate() {
        std::unique_lock<std::mutex> lock(mutex_);read_entered_=true;wake_.notify_all();
        check(wake_.wait_for(lock,std::chrono::seconds(4),[&]{return !read_blocked_;}),"read gate deadline");
    }
    void block_renewal() {
        std::lock_guard<std::mutex> lock(mutex_);renewal_blocked_=true;
    }
    void wait_for_renewal() {
        std::unique_lock<std::mutex> lock(mutex_);
        check(wake_.wait_for(lock,std::chrono::seconds(4),[&]{return renewal_entered_;}),"result renewal did not reach gate");
    }
    void release_renewal() {
        std::lock_guard<std::mutex> lock(mutex_);renewal_blocked_=false;wake_.notify_all();
    }
private:
    void gate() {
        std::unique_lock<std::mutex> lock(mutex_);entered_=true;wake_.notify_all();
        check(wake_.wait_for(lock,std::chrono::seconds(4),[&]{return released_;}),"terminal Worker release deadline");
    }
    RpcResponse handle(uint8_t command,const std::string &payload) {
        using namespace worker_rpc;
        if(command==inventory_command)++inventory_calls_;
        std::istringstream in(payload);std::string session;in>>std::quoted(session);
        check(session==incarnation(),"terminal Worker session mismatch");
        // These fixtures vary result retention, not computation compatibility.
        const auto computation_protocols=" "+std::to_string(WorkerInventory{}.task_protocol)+" "+
            std::to_string(WorkerInventory{}.remote_protocol);
        if(command==inventory_command && retention_fault_) {
            WorkerResourceConfig config;config.slots=1;config.threads=1;config.memory_bytes=64000000;
            return {0,"LEMO_WORKER_INVENTORY 3 \"terminal-worker\" "+quote(DuckDBExecutor::version())+
                computation_protocols+" \"duckdb_hash_2_0_0\" 1 1 64000000 0 1 1 "+quote(encode_worker_resources(config))+" 2"};
        }
        if(command==inventory_command)
            return {0,"LEMO_WORKER_INVENTORY 1 \"terminal-worker\" "+quote(DuckDBExecutor::version())+
                computation_protocols+" \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
        if(command==submit_command) {
            in>>std::ws;const auto request=decode_remote_task(std::string(std::istreambuf_iterator<char>(in),{}));
            const auto key=remote_task_key(request.spec.identity)+"-port-0-part-0";
            ResultManifest result{request.spec.identity,{{0,fs::path("/objects")/key,20,fs::file_size(file_)}}};
            {std::lock_guard<std::mutex> lock(mutex_);result_=result;++submissions_;}
            server_.publish(key,file_);return {0,"accepted"};
        }
        if(command==result_lease_command && retention_fault_) {
            std::string verb;in>>verb;
            if(verb=="release_query") {
                std::string query;in>>std::quoted(query);
                return {0,results_->release_query(query)?"released":"draining"};
            }
            if(verb=="release") {
                std::string key;in>>std::quoted(key);
                return {0,results_->release(key)?"released":"draining"};
            }
            unsigned ttl=0;in>>ttl;check(ttl>0,"missing retention fixture TTL");
            if(verb=="renew_query") {
                std::string query;in>>std::quoted(query);
                {
                    std::unique_lock<std::mutex> lock(mutex_);renewal_entered_=true;wake_.notify_all();
                    check(wake_.wait_for(lock,std::chrono::seconds(4),[&]{return !renewal_blocked_;}),"result renewal gate deadline");
                }
                results_->renew_query(query,ttl);return {0,"renewed"};
            }
            if(verb=="hold") {
                unsigned index=0;std::string digest,wire;in>>index>>std::quoted(digest)>>std::quoted(wire);
                const auto manifest=decode_result_manifest(wire);
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    check(index==0 && result_ && encode_result_manifest(*result_)==wire,"retention fixture manifest mismatch");
                    if(!retention_failed_) {
                        retention_failed_=true;
                        return {static_cast<uint8_t>(permanent_retention_?1:2),"injected result retention failure"};
                    }
                }
                return {0,results_->hold(manifest,index,digest,ttl,[this](const ResultManifest &value,uint32_t output) {
                    check(output==0 && result_ && encode_result_manifest(*result_)==encode_result_manifest(value),
                        "retention fixture source changed");
                    return std::make_unique<Source>(*this,value);
                })};
            }
            if(verb=="renew") {
                std::string key;in>>std::quoted(key);results_->renew(key,ttl);return {0,"renewed"};
            }
            throw std::runtime_error("unexpected result retention fixture action");
        }
        if(command==status_command) {
            if(race_==TerminalRace::CancelFirst)gate();
            if(race_==TerminalRace::FailFirst)return {0,"failed 1 \"fixture execution failed\" \"\""};
            if(race_==TerminalRace::WorkerCancelled)return {0,"cancelled 1 \"fixture worker cancelled\" \"\""};
            std::lock_guard<std::mutex> lock(mutex_);
            return {0,"succeeded 1 \"\" "+quote(encode_result_manifest(*result_))};
        }
        if(command==output_metadata_command) {
            in>>std::ws;
            const std::string manifest(std::istreambuf_iterator<char>(in),{});
            std::lock_guard<std::mutex> lock(mutex_);
            check(result_ && encode_result_manifest(*result_)==manifest,"terminal Worker output mismatch");
            const auto fingerprint=fingerprint_local_file(file_);
            check(fingerprint.bytes==result_->outputs.front().bytes,"terminal Worker output size changed");
            return {0,"LEMO_OUTPUT_HASHES 1 1 "+quote(fingerprint.sha256)};
        }
        if(command==close_query_command) {
            if(race_!=TerminalRace::CancelFirst && race_!=TerminalRace::WorkerCancelled)gate();
            return {0,"closed"};
        }
        if(command==cancel_command)return {0,"accepted"};
        throw std::runtime_error("unexpected terminal Worker RPC");
    }
    fs::path file_;
    TerminalRace race_;
    bool retention_fault_=false,retention_failed_=false,permanent_retention_=false;
    std::atomic<unsigned> inventory_calls_{0};
    unsigned submissions_=0;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool entered_=false,released_=false;
    bool renewal_blocked_=false,renewal_entered_=false,read_blocked_=false,read_entered_=false;
    std::optional<ResultManifest> result_;
    std::mutex cleanup_mutex_;
    std::atomic<bool> stopping_{false};
    NetworkServer server_;
    std::unique_ptr<WorkerNode> node_;
    std::unique_ptr<worker_detail::ResultStore> results_;
    std::unique_ptr<Fixture> fixture_;
};
void retention_recovery(const fs::path &root,const fs::path &file,const std::string &wire,bool permanent=false) {
    ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{},10000,
        [&](const NativeQuery &query,uint32_t,const std::string &,const lemo::PlanningCheck &) {
            return compile_native_query(query,{{"orders",TableDefinition({file},raw_schema())}},1);
        },{5000,10});
    TerminalWorker worker(root/"worker",file,TerminalRace::PublishFirst,true,permanent);worker.release();
    ConsumptionClient client(service.endpoint(),1000);const auto call=[&](const std::string &s){return client.service(cluster_request(s));};
    call("register \"terminal-worker\" "+quote(worker.incarnation())+" "+quote(worker.endpoint().str()));
    call("submit_cursor_plan 1 \"recover\" 1 \"reader\" "+quote(wire));
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    QueryStatus status;
    for(;;) {
        status=test_rpc::query_status(call("query_status \"recover\""));
        if(status.state=="succeeded" || status.state=="failed")break;
        check(std::chrono::steady_clock::now()<deadline,"retention resubmission deadline");std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    fs::path session;for(const auto &entry:fs::directory_iterator(root/"master"))
        if(entry.path().filename().string().rfind("session-",0)==0)session=entry.path();
    if(permanent) {
        check(status.state=="failed" && worker.submissions()==1 && !fs::exists(test::remote_result_directory(client.query_id("recover"))/"result-remote.txt"),
            "permanent result retention error recomputed or published");
        call("release \"recover\"");return;
    }
    check(status.state=="succeeded",status.message.c_str());
    check(worker.submissions()==2,"retention loss did not resubmit exactly one task attempt");
    std::ifstream marker(test::remote_result_directory(client.query_id("recover"))/"result-remote.txt");std::string magic,query;unsigned version=0;
    check(bool(marker>>magic>>version>>std::quoted(query)),"retention recovery marker");
    const auto files=read_remote_result(test::remote_result_directory(client.query_id("recover")),query);
    check(files.size()==1 && files[0].identity.attempt_id==1,"retention recovery published the old attempt");
    call("open_result 1 \"recover\" \"rows\" 20 4096");
    // One public fetch must remain pending at the server, without blocking
    // control RPCs. A timed-out fetch may be replayed at the same sequence.
    const auto assigned=client.query_id("recover");
    worker.block_read();
    struct ReleaseRead {TerminalWorker &worker;~ReleaseRead(){worker.release_read();}} release_read{worker};
    auto timed=std::async(std::launch::async,[&] {
        try {ClusterClient(service.endpoint(),100).fetch_batch(assigned,"rows",0);return false;}
        catch(const NetworkError &) {return true;}
    });
    worker.wait_for_read();
    check(test_rpc::query_status(call("query_status \"recover\" ")).state=="succeeded","pending fetch blocked query status");
    check(timed.get(),"fetch returned pending instead of respecting its deadline");
    // The expired RPC still owns its deferred slot until the read drains.
    // Fill the remaining slots with identical, replay-safe requests.
    std::atomic<unsigned> started{0};
    std::vector<std::future<wire::FetchBatchResponse>> concurrent;
    for(unsigned i=0;i<63;++i)concurrent.push_back(std::async(std::launch::async,[&] {
        ++started;
        try {return ClusterClient(service.endpoint(),3000).fetch_batch(assigned,"rows",0);}
        catch(const WorkerBusy &) {return wire::FetchBatchResponse{};}
    }));
    while(started!=63)std::this_thread::yield();
    bool saturated=false;
    const auto saturation_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(1);
    while(!saturated && std::chrono::steady_clock::now()<saturation_deadline) {
        try {ClusterClient(service.endpoint(),50).fetch_batch(assigned,"rows",0);}
        catch(const WorkerBusy &) {saturated=true;}
        catch(const NetworkError &) {}
    }
    check(saturated,"pending fetch admission limit was not enforced");
    check(test_rpc::query_status(call("query_status \"recover\" ")).state=="succeeded","fetch saturation blocked control RPCs");
    worker.release_read();
    wire::FetchBatchResponse direct;
    for(auto &request:concurrent) {
        const auto reply=request.get();
        if(reply.result_case()==wire::FetchBatchResponse::RESULT_NOT_SET)continue;
        check(reply.has_batch() && !reply.has_pending(),"public fetch did not return a batch");
        if(direct.has_batch())check(reply.SerializeAsString()==direct.SerializeAsString(),"concurrent same-sequence fetch changed the batch");
        else direct=reply;
    }
    check(direct.has_batch(),"no admitted fetch returned its batch");
    const auto first=direct.SerializeAsString();
    check(call("fetch_batch 1 \"recover\" \"rows\" 0")==first,"retention recovery changed a replayed batch");
    const auto batch=test_rpc::result_batch(first,{20,4096});
    check(batch.rows.size()==20,"retention recovery changed row count");
    for(size_t i=0;i<batch.rows.size();++i)check(batch.rows[i][0]==std::to_string(i),"retention recovery duplicated rows");
    worker.block_read();
    auto late=std::async(std::launch::async,[&] {
        try {ClusterClient(service.endpoint(),3000).fetch_batch(assigned,"rows",1);return false;}
        catch(const ResultFetchError &error) {return error.sqlstate=="57014";}
    });
    worker.wait_for_read();
    auto closing=std::async(std::launch::async,[&] {ClusterClient(service.endpoint(),3000).close_result(assigned,"rows");});
    const auto close_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
    for(;;) {
        bool fenced=false;
        try {ClusterClient(service.endpoint(),1000).open_result(assigned,"rows",{20,4096});}
        catch(const std::exception &) {fenced=true;}
        if(fenced)break;
        check(std::chrono::steady_clock::now()<close_deadline,"CloseResult did not fence replies before waiting for readers");
        std::this_thread::yield();
    }
    check(closing.wait_for(std::chrono::seconds(2))==std::future_status::ready,
        "explicit cursor close waited for the blocked ReadResult deadline");
    worker.release_read();closing.get();check(late.get(),"closed cursor delivered a late successful batch");
    call("release \"recover\"");
}
void capability_rejection(const fs::path &root,const fs::path &file,const std::string &wire) {
    ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{},10000,
        [&](const NativeQuery &query,uint32_t,const std::string &,const lemo::PlanningCheck &) {
            return compile_native_query(query,{{"orders",TableDefinition({file},raw_schema())}},1);
        },{5000,10});
    TerminalWorker worker(root/"worker",file,TerminalRace::CancelFirst);worker.release();
    check(NetworkClient(worker.endpoint(),1000).inventory(worker.incarnation()).result_lease_protocol==0,"legacy inventory guessed capability");
    ConsumptionClient client(service.endpoint(),1000);
    const auto call=[&](const std::string &request){return client.service(cluster_request(request));};
    call("register \"terminal-worker\" "+quote(worker.incarnation())+" "+quote(worker.endpoint().str()));
    const auto await_terminal=[&](const std::string &id) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            const auto status=test_rpc::query_status(call("query_status "+quote(id)));
            if(status.state=="succeeded" || status.state=="failed")return status;
            check(std::chrono::steady_clock::now()<deadline,"capability query deadline");std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    };
    const auto discovered=worker.inventory_calls();
    call("submit_cursor_plan 1 \"capability\" 1 \"reader\" "+quote(wire));
    const auto failed=await_terminal("capability");
    check(failed.state=="failed" && failed.sqlstate=="0A000" && !worker.was_submitted(),"unsupported Worker computed before capability rejection");
    check(worker.inventory_calls()==discovered,"dispatch re-probed an already registered result capability");
    call("release \"capability\"");
    call("submit_plan 1 \"legacy\" 1 \"reader\" "+quote(wire));
    check(await_terminal("legacy").state=="succeeded" && worker.was_submitted(),"legacy delivery rejected a legacy Worker");
    call("release \"legacy\"");
}
void maintenance_isolation(const fs::path &root,const fs::path &file,const std::string &wire) {
    // This scenario deliberately blocks a generated timing file. Diagnostics
    // are opt-in, so establish and restore that prerequisite explicitly.
    struct TraceEnvironment {
        std::optional<std::string> enabled,directory;
        ~TraceEnvironment() {
            if(enabled)::setenv("LEMO_QUERY_TRACE_ENABLED",enabled->c_str(),1);else ::unsetenv("LEMO_QUERY_TRACE_ENABLED");
            if(directory)::setenv("LEMO_QUERY_TRACE_DIR",directory->c_str(),1);else ::unsetenv("LEMO_QUERY_TRACE_DIR");
        }
    } trace;
    if(const auto value=lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"))trace.enabled=value;
    if(const auto value=lemo::get_environment("LEMO_QUERY_TRACE_DIR"))trace.directory=value;
    check(::setenv("LEMO_QUERY_TRACE_ENABLED","1",1)==0 &&
        ::setenv("LEMO_QUERY_TRACE_DIR",(root/"traces").c_str(),1)==0,"cannot enable fixture diagnostics");
    QueryConsumptionOptions consumption{500,10};consumption.result_renew_ms=20;
    ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{},10000,
        [&](const NativeQuery &query,uint32_t,const std::string &principal,const lemo::PlanningCheck &) {
            if(principal=="fail")throw std::runtime_error("fixture planning failure");
            return compile_native_query(query,{{"orders",TableDefinition({file},raw_schema())}},1);
        },consumption);
    TerminalWorker worker(root/"worker",file,TerminalRace::PublishFirst,true);worker.release();worker.block_renewal();
    struct Unblock {TerminalWorker &worker;~Unblock(){worker.release_renewal();}} unblock{worker};
    ConsumptionClient client(service.endpoint(),1000);
    const auto call=[&](const std::string &request){return client.service(cluster_request(request));};
    call("register \"terminal-worker\" "+quote(worker.incarnation())+" "+quote(worker.endpoint().str()));
    call("submit_cursor_plan 1 \"renewing\" 1 \"reader\" "+quote(wire));
    auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(test_rpc::query_status(call("query_status \"renewing\"")).state!="succeeded") {
        check(std::chrono::steady_clock::now()<deadline,"renewal fixture query did not succeed");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    worker.wait_for_renewal();
    fs::path session;
    for(const auto &entry:fs::directory_iterator(root/"master"))
        if(entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0)session=entry.path();
    check(!session.empty(),"maintenance test session missing");
    call("submit_plan 1 \"expired\" 1 \"fail\" "+quote(wire));
    deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    while(call("diagnostics").find("\"expired\"")!=std::string::npos) {
        check(test_rpc::query_status(call("query_status \"renewing\"")).state=="succeeded","blocked renewal changed execution state");
        check(std::chrono::steady_clock::now()<deadline,"slow renewal blocked another query's expiry cleanup");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    worker.release_renewal();
    // FIFO open is a deterministic slow diagnostic read. The reader remains
    // blocked until this scope opens its writer; status must progress first.
    const auto events=session/client.query_id("renewing")/"stage-statistics.txt",saved=session/client.query_id("renewing")/"statistics.saved";
    fs::rename(events,saved);check(::mkfifo(events.c_str(),0600)==0,"cannot create diagnostic gate");
    {
        struct ReadGate {
            fs::path fifo,saved;
            std::future<wire::ObservationsResponse> reader;
            ~ReadGate() {
                const int fd=::open(fifo.c_str(),O_RDWR|O_NONBLOCK);
                if(reader.valid())reader.wait();
                if(fd>=0)::close(fd);
                std::error_code error;fs::remove(fifo,error);fs::rename(saved,fifo,error);
            }
        } gate{events,saved,std::async(std::launch::async,[endpoint=service.endpoint()] {
            return ClusterClient(endpoint,3000).observe();
        })};
        check(gate.reader.wait_for(std::chrono::milliseconds(100))==std::future_status::timeout,"diagnostic read did not block");
        check(test_rpc::query_status(call("query_status \"renewing\"")).state=="succeeded",
            "diagnostic file read blocked query registry RPC");
    }
    call("release \"renewing\"");
    std::cout<<"PASS slow result renewal permits independent expiry cleanup; slow diagnostic read permits query status\n";
}
void terminal_races(const fs::path &root,const fs::path &file,const std::string &wire) {
    for(const auto race:{TerminalRace::CancelFirst,TerminalRace::PublishFirst,TerminalRace::FailFirst,
                         TerminalRace::ExpireAfterPublish,TerminalRace::WorkerCancelled}) {
        const auto directory=root/std::to_string(static_cast<int>(race));
        NetworkOptions options;options.rpc_timeout_ms=5000;
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",directory/"master",options,10000,
            [&](const NativeQuery &query,uint32_t,const std::string &,const lemo::PlanningCheck &) {
                return compile_native_query(query,{{"orders",TableDefinition({file},raw_schema())}},1);
            },{500,10});
        TerminalWorker worker(directory/"worker",file,race);
        ConsumptionClient client(service.endpoint(),2000);
        auto call=[&](const std::string &body){
            try {return client.service(cluster_request(body));}
            catch(const std::exception &e) {
                throw std::runtime_error("terminal race "+std::to_string(static_cast<int>(race))+" "+body+": "+e.what());
            }
        };
        call("register \"terminal-worker\" "+quote(worker.incarnation())+" "+quote(worker.endpoint().str()));
        call("submit_plan 1 \"race\" 1 \"reader\" "+quote(wire));
        fs::path session;
        for(const auto &entry:fs::directory_iterator(directory/"master"))
            if(entry.path().filename().string().rfind("session-",0)==0)session=entry.path();
        if(race!=TerminalRace::WorkerCancelled) {
            // Expiry is injected only after the handoff gate. Keep the consumer
            // alive during planning/execution, including slow parallel runs.
            worker.wait_for_gate([&]{call("query_status \"race\"");});
            check(test_rpc::query_status(call("query_status \"race\"")).state=="running","gate did not hold service handoff");
            if(race==TerminalRace::ExpireAfterPublish) {
                check(fs::is_regular_file(session/client.query_id("race")/"result.parquet"),"consumer expiry preceded publication");
                // Let the real consumption deadline pass while cleanup is held.
                // The subsequent rejection proves expiry; timing alone is not evidence.
                std::this_thread::sleep_for(std::chrono::milliseconds(650));
                bool expired=false;
                try {call("query_status \"race\"");}catch(const std::exception &e){expired=std::string(e.what()).find("lease expired")!=std::string::npos;}
                check(expired,"consumer did not expire during publication handoff");
            } else {
                const bool cancel_first=race==TerminalRace::CancelFirst;
                if(race==TerminalRace::PublishFirst)
                    check(fs::is_regular_file(session/client.query_id("race")/"result.parquet"),"cleanup gate preceded publication");
                check(call("cancel \"race\"")==(cancel_first?"accepted":"terminal"),"cancel ignored Coordinator terminal decision");
            }
            worker.release();
        }
        const auto expected=race==TerminalRace::CancelFirst || race==TerminalRace::WorkerCancelled ? "cancelled" :
            race==TerminalRace::FailFirst ? "failed" : "succeeded";
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(4);
        if(race==TerminalRace::ExpireAfterPublish) {
            while(call("diagnostics").find("\"race\"")!=std::string::npos) {
                check(std::chrono::steady_clock::now()<deadline,"expired published result not reclaimed");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            const auto observation=call("observe");
            check(observation.find("\"race\" \"succeeded\"")!=std::string::npos,"consumer expiry overwrote published success");
            check(!fs::exists(session/client.query_id("race")),"expired published result directory retained");
        } else {
            for(;;) {
                const auto status=test_rpc::query_status(call("query_status \"race\""));
                if(status.state!="running" && status.state!="queued") {
                    check(status.state==expected,"wrong terminal handoff outcome");break;
                }
                check(std::chrono::steady_clock::now()<deadline,"terminal handoff deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            if(race==TerminalRace::PublishFirst) {
                call("open_result 1 \"race\" \"cursor\" 20 4096");
                check(test_rpc::result_batch(call("fetch_batch 1 \"race\" \"cursor\" 0"),{20,4096}).columns>0,"rejected cancel lost published result");
                call("close_result 1 \"race\" \"cursor\"");
                check(test_rpc::query_status(call("query_status \"race\"")).state=="succeeded","cursor close changed execution result");
            }
            if(race==TerminalRace::CancelFirst)check(!fs::exists(session/client.query_id("race")/"result.parquet"),"accepted cancel published result");
            call("release \"race\"");
        }
    }
    std::cout<<"PASS deterministic cancel-first, publish-first, failure-first, published-consumer expiry and Worker cancellation handoff\n";
}
#include "result_retention_contracts.hpp"
int main(int argc,char **argv){
    auto root=fs::temp_directory_path()/("lemo-consumption-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        if(argc==2 && std::string(argv[1])=="--retention-events") {result_retention_contracts(root);fs::remove_all(root);return 0;}
        test::ScopedRemoteDiagnostics diagnostics(root/"remote-diagnostics");DuckDBExecutor db((root/"fixture").string());auto file=root/"source.parquet";
        db.query("COPY (SELECT i::BIGINT AS user_id, i::BIGINT AS amount FROM range(20) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        const auto plan=test::scan_query_fixture("orders",TableDefinition({file},raw_schema()));
        const auto wire=encode_native_query(plan);std::atomic<unsigned> resolved{0};
        capability_rejection(root/"capability",file,wire);
        retention_recovery(root/"retention-recovery",file,wire);
        retention_recovery(root/"retention-permanent",file,wire,true);
        terminal_races(root/"terminal-races",file,wire);
        maintenance_isolation(root/"maintenance-isolation",file,wire);
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{},5000,
            [&](const NativeQuery &bound,uint32_t partitions,const std::string &principal,const lemo::PlanningCheck &){
                ++resolved;if(principal=="fail")throw std::runtime_error("fixture planning failure");
                if(principal=="gated")std::this_thread::sleep_for(std::chrono::milliseconds(1200));
                return compile_native_query(bound,{{"orders",TableDefinition({file},raw_schema())}},partitions);
            },{500,20});
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
        WorkerRegistration registration(service.endpoint(),worker,50);ConsumptionClient client(service.endpoint(),1000);
        auto call=[&](const std::string &s){return client.service(cluster_request(s));};
        auto submit=[&](const std::string &id,const std::string &principal="reader"){
            return call("submit_plan 1 "+quote(id)+" 2 "+quote(principal)+" "+quote(wire));};
        auto terminal=[&](const std::string &id){
            auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            for(;;){auto s=call("status "+quote(id));if(s.find(" succeeded ")!=std::string::npos)return;
                check(s.find(" failed ")==std::string::npos,s.c_str());check(std::chrono::steady_clock::now()<deadline,"completion deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));}
        };
        bool unknown_rejected=false;
        try {call("cancel \"unknown\"");}catch(const std::exception &){unknown_rejected=true;}
        check(unknown_rejected,"unknown cancellation created a historical fence");
        check(submit("unknown")=="accepted","new submission");terminal("unknown");
        check(call("release \"unknown\"")=="released","query release");
        submit("release-retry");terminal("release-retry");
        fs::path session;
        for(const auto &entry:fs::directory_iterator(root/"master"))
            if(entry.path().filename().string().rfind("session-",0)==0)session=entry.path();
        check(!session.empty(),"missing release retry namespace");
        const auto saved_session=session.string()+"-cleanup-fixture";
        fs::rename(session,saved_session);
        // Block access through the parent without relying on user permissions.
        fs::create_symlink(session.filename(),session);
        bool rejected=false;
        try {call("release \"release-retry\"");} catch(const std::exception &){rejected=true;}
        check(rejected && fs::exists(fs::path(saved_session)/client.query_id("release-retry")/"result.parquet"),"failed release deleted retained result");
        rejected=false;
        try {call("open_result 1 \"release-retry\" \"cursor\" 2 512");}
        catch(const std::exception &e){rejected=std::string(e.what()).find("release requested")!=std::string::npos ||
            std::string(e.what()).find("lease expired")!=std::string::npos;}
        check(rejected,"failed release allowed a new consuming cursor");
        check(fs::remove(session),"cannot repair cleanup fixture path");
        fs::rename(saved_session,session);
        const auto release_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(fs::exists(session/client.query_id("release-retry"))) {
            check(std::chrono::steady_clock::now()<release_deadline,"release cleanup did not retry autonomously");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        // Files may disappear just before the registry entry is erased.
        const auto registry_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(call("diagnostics").find("\"release-retry\"")!=std::string::npos) {
            check(std::chrono::steady_clock::now()<registry_deadline,"release registry cleanup deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        bool released_rejected=false;
        try {call("release \"release-retry\"");}catch(const std::exception &){released_rejected=true;}
        check(released_rejected,"released ID was still retained");
        check(!fs::exists(session/".released-ids") && !fs::exists(session/".cancelled-ids"),"query lifecycle wrote control markers");
        check(call("submit_cursor_plan 1 \"remote-abandon\" 2 \"reader\" "+quote(wire))=="accepted","remote abandon submit");
        terminal("remote-abandon");
        std::ifstream remote_marker(test::remote_result_directory(client.query_id("remote-abandon"))/"result-remote.txt");
        std::string remote_magic,remote_query;unsigned remote_version=0;
        check(bool(remote_marker>>remote_magic>>remote_version>>std::quoted(remote_query)),"remote abandon marker");
        const auto abandoned=read_remote_result(test::remote_result_directory(client.query_id("remote-abandon")),remote_query);
        call("open_result 1 \"remote-abandon\" \"remote\" 2 512");call("fetch_batch 1 \"remote-abandon\" \"remote\" 0");
        const auto remote_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(call("diagnostics").find("\"remote-abandon\"")!=std::string::npos) {
            check(std::chrono::steady_clock::now()<remote_deadline,"abandoned remote consumer retained");
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        check(!fs::exists(session/client.query_id("remote-abandon")),"expired remote consumer retained Master files");
        rejected=false;
        try {RpcClient(abandoned.front().owner,1000).download(abandoned.front().key,abandoned.front().bytes,root/"expired-remote.parquet");}
        catch(const NetworkError &){rejected=true;}
        check(rejected,"expired remote consumer retained Worker payload");
        submit("alive");terminal("alive");
        call("open_result 1 \"alive\" \"cursor\" 2 512");call("fetch_batch 1 \"alive\" \"cursor\" 0");
        for(int i=0;i<15;++i){call("status \"alive\"");std::this_thread::sleep_for(std::chrono::milliseconds(50));}
        check(test_rpc::result_batch(call("fetch_batch 1 \"alive\" \"cursor\" 1"),{2,512}).columns>0,"renewed consumer lost cursor");
        // Drop every frontend operation as a killed backend would. Reaper must
        // close its stream, erase the result and fence the request ID.
        auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(call("diagnostics").find("\"alive\"")!=std::string::npos){
            check(call("observe").find("LEMO_OBSERVATIONS 2")==0,"observation protocol");check(std::chrono::steady_clock::now()<deadline,"abandoned result retained");std::this_thread::sleep_for(std::chrono::milliseconds(20));}
        rejected=false;try{call("release \"alive\"");}catch(const std::exception &){rejected=true;}
        check(rejected,"expired query ID remained live");
        const auto expired_id=client.query_id("alive");
        submit("alive");terminal("alive");
        check(client.query_id("alive")!=expired_id,"new submission reused an expired query ID");
        call("release \"alive\"");
        check(call("observe").find("\"alive\"")!=std::string::npos,"released execution observation lost");
        // Never observe this execution before release. Its bounded retained
        // diagnostic must still be rendered on the first client request.
        submit("lazy-plan");terminal("lazy-plan");call("release \"lazy-plan\"");
        std::vector<std::future<std::string>> descriptions;
        for(unsigned i=0;i<4;++i)descriptions.push_back(std::async(std::launch::async,[&] {
            const auto retained=ClusterClient(service.endpoint(),3000).observe();
            for(const auto &entry:retained.queries())if(entry.id()==client.query_id("lazy-plan"))return entry.execution_plan();
            return std::string{};
        }));
        const auto description=descriptions.front().get();
        check(description.find("LEMO_PLAN 1")==0 && description.size()<=32768,
            "first observation after release lost bounded lazy execution plan");
        for(size_t i=1;i<descriptions.size();++i)
            check(descriptions[i].get()==description,"concurrent observations changed cached execution plan");
        const auto before_gated=resolved.load();
        // The service now admits 64 independent planning callers. Fill that
        // capacity before asserting that an additional queued request expires.
        for(unsigned i=0;i<64;++i)submit("gated-"+std::to_string(i),"gated");
        submit("queued");
        deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;){const auto d=call("diagnostics");if(d.find("LEMO_QUERIES 1 0")!=std::string::npos)break;
            check(std::chrono::steady_clock::now()<deadline,"expired queued/running query retained");std::this_thread::sleep_for(std::chrono::milliseconds(20));}
        check(resolved==before_gated+64,"expired queued query was planned/executed");
        submit("failure","fail");
        deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        for(;;){const auto s=test_rpc::query_status(call("query_status \"failure\""));if(s.state=="failed"){
                check(s.phase=="planning" && s.sqlstate=="XX000" && s.message=="fixture planning failure","structured failure");break;}
            check(std::chrono::steady_clock::now()<deadline,"failure deadline");std::this_thread::sleep_for(std::chrono::milliseconds(5));}
        call("release \"failure\"");
        submit("healthy");terminal("healthy");call("release \"healthy\"");
        for(int i=0;i<20;++i) {
            const auto id="bounded-"+std::to_string(i);submit(id,"fail");
            auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(test_rpc::query_status(call("query_status "+std::string("\"")+id+"\"")).state!="failed") {
                check(std::chrono::steady_clock::now()<until,"bounded history failure deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            call("release "+std::string("\"")+id+"\"");
        }
        const auto observed=call("observe");
        std::istringstream observation_header(observed);std::string magic;unsigned version=0,count=0;uint64_t sampled=0;
        observation_header>>magic>>version>>sampled>>count;check(version==2 && sampled>0 && count==16,"bounded observation count");
        check(observed.rfind("LEMO_OBSERVATIONS 2 ",0)==0 && observed.find("\"bounded-19\"")!=std::string::npos &&
            observed.find("\"bounded-0\"")==std::string::npos,"observation history must be bounded");
        std::cout<<"PASS unknown-ID rejection, consumer renewal, killed-consumer reclamation, queued/running expiry and healthy recovery\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<" artifacts="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
