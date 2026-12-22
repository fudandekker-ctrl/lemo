#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/async_log.hpp"
#include "../../../../tests/rpc_fixture.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "../src/work_pool.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/server.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <set>
#include <spawn.h>
#include <sys/wait.h>
#include <signal.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sstream>
#include <system_error>
#include <fstream>
#include <future>
#include <iostream>
#include <iterator>
#include <thread>
#include <vector>
#include <unistd.h>

extern char **environ;
using namespace lemo;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void wait_for(const std::function<bool()> &predicate) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!predicate()) {
        check(std::chrono::steady_clock::now() < deadline, "test state wait expired");
        std::this_thread::sleep_for(1ms);
    }
}
bool has_download_staging(const fs::path &directory) {
    for(const auto &entry:fs::directory_iterator(directory))
        if(entry.path().filename().string().rfind(".lemo-download-",0)==0)return true;
    return false;
}
void membership_inventory_identity(const fs::path &root) {
    WorkerInventory expected;
    expected.worker_id="identity-worker";expected.duckdb_version="v2.0.0";
    expected.slots=expected.resource_config.slots;
    expected.threads=expected.resource_config.threads;
    expected.memory_bytes=expected.resource_config.memory_bytes;
    expected.resource_revision=1;expected.snapshot_sequence=1;
    expected.registration_protocol=1;expected.installed_registration="registration";
    expected.registration_ready=true;
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    ClusterFixture fixture(server,[&](const std::string &request) {
        cluster_protocol::Reader in(request);
        check(in.word()=="heartbeat_report","unexpected identity fixture command");
        (void)in.text(80);(void)in.text(80);(void)in.text(80);
        const auto actual=test_fixture::decode_fixture_worker_inventory(in.text(1024*1024));in.end();
        check(actual.root_lock_identity==expected.root_lock_identity &&
            actual.previous_incarnation==expected.previous_incarnation &&
            actual.boot_sequence_id==expected.boot_sequence_id && actual.boot_generation==expected.boot_generation,
            "heartbeat fixture changed Worker restart identity");
        check(actual.installed_registration==expected.installed_registration && actual.registration_ready,
            "heartbeat fixture changed registration readiness");
        return std::string("accepted");
    });
    server.start();
    ClusterClient client(server.endpoint(),1000);
    for (unsigned boot=0;boot<3;++boot) {
        if (boot) {
            expected.root_lock_identity=std::string(64,'a');
            expected.boot_sequence_id=std::string(32,'b');expected.boot_generation=boot;
            if (boot==2)expected.previous_incarnation=std::string(32,'c');
        }
        wire::HeartbeatReportRequest request;
        request.set_worker_id(expected.worker_id);request.set_incarnation(std::string(32,'d'));
        request.set_registration(expected.installed_registration);
        *request.mutable_inventory()=protobuf::to_wire(expected);
        check(client.call<wire::Ack>(request,&wire::Cluster::Stub::HeartbeatReport).state()=="accepted",
            "identity heartbeat was not accepted");
    }
}
void work_pool_startup_contracts() {
    for (const size_t fail_at : {size_t(0),size_t(1),size_t(3)}) {
        std::atomic<size_t> entered{0},exited{0};size_t launched=0;bool failed=false;
        try {
            transport_detail::WorkPool pool(4,32,[&](auto action) -> std::thread {
                if(launched==fail_at) {
                    wait_for([&] {return entered==fail_at;});
                    throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again),
                        "injected thread creation failure");
                }
                ++launched;
                return std::thread([&,action=std::move(action)]() mutable {++entered;action();++exited;});
            });
        } catch(const std::system_error &error) {
            failed=error.code()==std::errc::resource_unavailable_try_again;
        }
        check(failed && launched==fail_at && exited==launched,
            "pool startup failure lost its original error or left live threads");
    }
}
// Real streams on one channel: activity on one download must not extend
// another download's idle deadline (transport's per-stream contract).
class TimeoutDownloadService : public wire::Transport::Service {
public:
    std::atomic<unsigned> cancelled{0},started{0},stalled_started{0};
    grpc::Status Download(grpc::ServerContext *context, const wire::ArtifactRequest *request,
        grpc::ServerWriter<wire::ArtifactChunk> *writer) override {
        ++started;
        wire::ArtifactChunk chunk;chunk.set_data("x");
        if(request->key()=="progress") {
            for(unsigned i=0;i<12;++i) {
                if(!writer->Write(chunk))return grpc::Status::CANCELLED;
                std::this_thread::sleep_for(75ms);
            }
            return grpc::Status::OK;
        }
        if(request->key()=="complete") {writer->Write(chunk);return grpc::Status::OK;}
        ++stalled_started;
        if(request->key()=="partial")writer->Write(chunk);
        const auto limit=std::chrono::steady_clock::now()+5s;
        while(!context->IsCancelled() && std::chrono::steady_clock::now()<limit)
            std::this_thread::sleep_for(1ms);
        if(context->IsCancelled())++cancelled;
        return grpc::Status::CANCELLED;
    }
};
void download_connection_timeout(const fs::path &root) {
    // Reserve an unused loopback port without listening. No unrelated server
    // can acquire this address while wait_for_ready keeps the RPC pending.
    transport_detail::Socket reserved(::socket(AF_INET,SOCK_STREAM,0));
    check(reserved.fd>=0,"cannot reserve timeout fixture socket");
    sockaddr_in address{};address.sin_family=AF_INET;address.sin_addr.s_addr=htonl(INADDR_LOOPBACK);
    check(::bind(reserved.fd,reinterpret_cast<const sockaddr *>(&address),sizeof(address))==0,
        "cannot bind timeout fixture socket");
    socklen_t size=sizeof(address);
    check(::getsockname(reserved.fd,reinterpret_cast<sockaddr *>(&address),&size)==0,
        "cannot read timeout fixture port");
    const Endpoint endpoint{"127.0.0.1",ntohs(address.sin_port)};
    bool expired=false;
    const auto started=std::chrono::steady_clock::now();
    try {RpcClient(endpoint,400).download("not-connected",1,root/"timeout-connect");}
    catch(const NetworkError &error) {
        const std::string detail=error.what();
        expired=detail.find("watchdog_expired=1")!=std::string::npos &&
            detail.find("received=0 ")!=std::string::npos;
    }
    check(expired && std::chrono::steady_clock::now()-started<3s,
        "connection readiness wait escaped the download idle timeout");
    check(!fs::exists(root/"timeout-connect") && !has_download_staging(root),
        "connection timeout left a destination or staging file");
}
void download_cancellation_contracts(const fs::path &root) {
    TimeoutDownloadService service;grpc::ServerBuilder builder;int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);builder.RegisterService(&service);
    auto server=builder.BuildAndStart();check(bool(server),"cancel fixture failed to start");
    struct Stop {grpc::Server &server;~Stop(){server.Shutdown();server.Wait();}} stop{*server};
    const Endpoint endpoint{"127.0.0.1",static_cast<uint16_t>(port)};
    auto flowing=std::async(std::launch::async,[&]{RpcClient(endpoint,10000).download("progress",12,root/"cancel-peer");});
    for(bool partial:{false,true}) {
        CancellationSource source;std::atomic<unsigned> received{0};const auto before=service.stalled_started.load();
        const auto destination=root/(partial?"cancel-partial":"cancel-idle");
        std::future<bool> pending;
        struct Cancel {CancellationSource &source;~Cancel(){source.cancel();}} cancel{source};
        pending=std::async(std::launch::async,[&]{
            try {RpcClient(endpoint,10000).download(partial?"partial":"idle",12,destination,CancellationContext{}.with(source.token()),[&](const char *,size_t){++received;});}
            catch(const Cancelled &){return true;}return false;
        });
        wait_for([&]{return service.stalled_started>before && (!partial || received>0);});source.cancel();
        check(pending.wait_for(2s)==std::future_status::ready && pending.get(),"stalled stream cancellation waited for its 10s idle timeout");
        check(!fs::exists(destination),"cancelled stream published partial bytes");
    }
    flowing.get();check(fs::file_size(root/"cancel-peer")==12,"cancellation closed an unrelated stream on the same channel");
    wait_for([&]{return service.cancelled==2;});
    CancellationSource early;early.cancel();bool cancelled=false;
    try {RpcClient(endpoint,10000).download("idle",12,root/"cancel-early",CancellationContext{}.with(early.token()));}
    catch(const Cancelled &){cancelled=true;}
    check(cancelled && !fs::exists(root/"cancel-early") && !has_download_staging(root),"early cancellation leaked download staging");
    std::cerr<<"PASS explicit download cancellation: idle partial early same-channel peer and private staging cleanup\n";
}
void download_timeout_contracts(const fs::path &root) {
    TimeoutDownloadService service;
    grpc::ServerBuilder builder;int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&service);
    auto server=builder.BuildAndStart();check(bool(server),"timeout fixture failed to start");
    struct Stop { grpc::Server &server;~Stop(){server.Shutdown();server.Wait();} } stop{*server};
    const Endpoint endpoint{"127.0.0.1",static_cast<uint16_t>(port)};
    auto flowing=std::async(std::launch::async,[&] {
        RpcClient(endpoint,400).download("progress",12,root/"timeout-progress");
    });
    std::vector<std::future<void>> stalled;
    for(unsigned i=0;i<16;++i)stalled.push_back(std::async(std::launch::async,[&,i] {
        const auto path=root/("timeout-idle-"+std::to_string(i));
        bool expired=false;
        try {RpcClient(endpoint,400).download(i%2?"partial":"idle",12,path);}
        catch(const NetworkError &error) {
            const std::string detail=error.what();
            expired=detail.find("watchdog_expired=1")!=std::string::npos &&
                detail.find(i%2?"received=1 ":"received=0 ")!=std::string::npos;
        }
        check(expired && !fs::exists(path),"idle stream did not expire independently or published partial bytes");
    }));
    for(auto &call:stalled)call.get();
    flowing.get();
    check(fs::file_size(root/"timeout-progress")==12,"progress was treated as a whole-stream deadline");
    wait_for([&]{return service.cancelled==16;});
    check(!has_download_staging(root),"timeout left a private staging file");
    // Cancellation from a consumer must preserve its original exception and
    // drain the timer before its stack-owned ClientContext is destroyed.
    bool cancelled=false;
    try {RpcClient(endpoint,400).download("progress",12,root/"timeout-cancel",{},
        [](const char *,size_t){throw std::logic_error("consumer-cancel");});}
    catch(const NetworkError &){throw std::runtime_error("consumer error became a network timeout");}
    catch(const std::logic_error &error){cancelled=std::string(error.what())=="consumer-cancel";}
    check(cancelled && !fs::exists(root/"timeout-cancel") && !has_download_staging(root),
        "consumer cancellation lost its exception or staging cleanup");
    // Slow local consumption must not expire a network wait. A server that
    // never finishes still times out after the consumer returns.
    std::promise<void> consuming,release;
    auto consuming_future=consuming.get_future(),released=release.get_future();
    auto last_chunk=std::async(std::launch::async,[&] {
        bool expired=false;
        try {RpcClient(endpoint,400).download("partial",1,root/"timeout-last-chunk",{},
            [&](const char *,size_t){consuming.set_value();released.wait();});}
        catch(const NetworkError &error) {
            const std::string detail=error.what();
            expired=detail.find("watchdog_expired=1")!=std::string::npos &&
                detail.find("expected=1 received=1 ")!=std::string::npos;
        }
        check(expired,"receiving the last chunk bypassed the unfinished stream timeout");
    });
    try {
        check(consuming_future.wait_for(3s)==std::future_status::ready,"last-chunk consumer did not start");
        std::this_thread::sleep_for(600ms);
        check(service.cancelled==16,"local consumer time was charged as network idle");
    } catch(...) {release.set_value();last_chunk.wait();throw;}
    release.set_value();last_chunk.get();
    wait_for([&]{return service.cancelled==17;});
    RpcClient(endpoint,400).download("complete",1,root/"slow-consumer",{},
        [](const char *,size_t){std::this_thread::sleep_for(600ms);});
    check(fs::file_size(root/"slow-consumer")==1,"completed stream failed after slow local consumption");
    check(!fs::exists(root/"timeout-last-chunk") && !has_download_staging(root),
        "unfinished stream published its last chunk or leaked staging");
    download_connection_timeout(root);
    std::cerr<<"PASS shared download timers: 16 idle/partial streams, independent progress, cancellation cleanup, last-chunk and connection timeout\n";
}
// Exercise the server lifecycle pool independently of per-process client
// admission: raw stubs model concurrent calls from separate Worker processes.
void lifecycle_burst_contract(const fs::path &root) {
    std::mutex mutex;std::condition_variable changed;bool release=false;
    std::atomic<unsigned> entered{0},accepted{0},rejected{0},heartbeats{0};
    ServerOptions options{32768,1024,12}; // Production master; lifecycle defaults stay 2/32.
    options.heartbeat_threads=1;
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root,options);
    class BurstService final : public wire::Cluster::CallbackService {
        NetworkServer &server_;
        std::function<void()> status_,heartbeat_;
    public:
        BurstService(NetworkServer &server,std::function<void()> status,std::function<void()> heartbeat)
            :server_(server),status_(std::move(status)),heartbeat_(std::move(heartbeat)){server.add_service(this);}
        grpc::ServerUnaryReactor *TaskStatusUpdates(grpc::CallbackServerContext *context,
            const wire::TaskStatusUpdatesRequest *,wire::Ack *response) override {
            return server_.dispatch(context,[this,response]{status_();response->set_state("accepted");},RpcDispatch::Lifecycle);
        }
        grpc::ServerUnaryReactor *HeartbeatReport(grpc::CallbackServerContext *context,
            const wire::HeartbeatReportRequest *,wire::Ack *response) override {
            return server_.dispatch(context,[this,response]{heartbeat_();response->set_state("accepted");},RpcDispatch::Heartbeat);
        }
    } service(server,[&] {
        ++entered;std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock,5s,[&]{return release;}),"lifecycle burst gate expired");
    },[&]{++heartbeats;});
    server.start();
    struct Shutdown {NetworkServer &server;~Shutdown(){server.stop();server.join();}} shutdown{server};
    auto stub=wire::Cluster::NewStub(transport_detail::channel_for(server.endpoint(),false,true));
    std::vector<std::future<void>> callers;
    const auto unblock=[&]{{std::lock_guard<std::mutex> lock(mutex);release=true;}changed.notify_all();};
    struct Release {std::function<void()> action;~Release(){action();}} cleanup{unblock};
    const auto status_call=[&] {
        grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+10s);
        wire::TaskStatusUpdatesRequest request;wire::Ack response;
        const auto status=stub->TaskStatusUpdates(&context,request,&response);
        if(status.error_code()==grpc::StatusCode::RESOURCE_EXHAUSTED) {
            check(status.error_message()=="RPC dispatch queue full or stopping","burst rejection did not come from server dispatch");++rejected;
        } else {check(status.ok() && response.state()=="accepted","admitted status call failed");++accepted;}
    };
    // Start both running handlers first, then fill the 32 stable queue slots.
    for(unsigned i=0;i<2;++i)callers.push_back(std::async(std::launch::async,status_call));
    wait_for([&]{return entered==2;});
    for(unsigned i=0;i<38;++i)callers.push_back(std::async(std::launch::async,status_call));
    wait_for([&]{return rejected==6;});
    const auto heartbeat=[&] {
        grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+1s);
        wire::HeartbeatReportRequest request;wire::Ack response;
        return stub->HeartbeatReport(&context,request,&response);
    };
    const auto full=heartbeat();
    check(full.ok() && heartbeats==1 && entered==2,
        "full lifecycle pool blocked the isolated heartbeat handler");
    // Stats enters the ordinary control pool; Health alone would not test it.
    (void)RpcClient(server.endpoint(),1000).stats();
    check(RpcClient(server.endpoint(),1000).health()==server.incarnation(),"lifecycle burst blocked health");
    unblock();for(auto &caller:callers)caller.get();
    check(accepted==34 && rejected==6 && entered==34,"lifecycle queue lost work or exceeded its 2+32 bound");
    check(heartbeat().ok() && heartbeats==2,"heartbeat did not recover after lifecycle backlog drained");
    std::cout<<"LIFECYCLE_BURST running=2 queued=32 accepted="<<accepted<<" rejected="<<rejected
        <<" heartbeat_isolated=1 control_progress=1 heartbeat_recovered="<<heartbeats<<'\n';
}
void heartbeat_overload_and_shutdown(const fs::path &root) {
    // A disabled heartbeat pool must not invalidate a smaller existing server.
    {
        ServerOptions limits;limits.connection_limit=1;limits.pending_limit=1;limits.lifecycle_pending_limit=1;
        NetworkServer disabled({"127.0.0.1",0},"127.0.0.1",root/"disabled",limits);
    }
    for(const auto invalid : {size_t(0),size_t(129)}) {
        ServerOptions limits;limits.heartbeat_threads=1;limits.heartbeat_pending_limit=invalid;
        bool rejected=false;
        try {NetworkServer bad({"127.0.0.1",0},"127.0.0.1",root/"invalid",limits);}
        catch(const std::exception &){rejected=true;}
        check(rejected,"enabled heartbeat pool accepted an invalid queue bound");
    }
    std::mutex mutex;std::condition_variable changed;bool release=false;
    std::atomic<unsigned> entered{0},finished{0},rejected{0};
    ServerOptions options;options.heartbeat_threads=1;options.heartbeat_pending_limit=2;
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root,options);
    class Service final : public wire::Cluster::CallbackService {
        NetworkServer &server_;std::function<void()> heartbeat_;
    public:
        Service(NetworkServer &server,std::function<void()> heartbeat)
            :server_(server),heartbeat_(std::move(heartbeat)){server.add_service(this);}
        grpc::ServerUnaryReactor *HeartbeatReport(grpc::CallbackServerContext *context,
            const wire::HeartbeatReportRequest *,wire::Ack *response) override {
            return server_.dispatch(context,[this,response]{heartbeat_();response->set_state("accepted");},RpcDispatch::Heartbeat);
        }
        grpc::ServerUnaryReactor *TaskStatusUpdates(grpc::CallbackServerContext *context,
            const wire::TaskStatusUpdatesRequest *,wire::Ack *response) override {
            return server_.dispatch(context,[response]{response->set_state("accepted");},RpcDispatch::Lifecycle);
        }
    } service(server,[&] {
        ++entered;std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock,5s,[&]{return release;}),"heartbeat shutdown gate expired");++finished;
    });
    server.start();
    struct Shutdown {NetworkServer &server;~Shutdown(){server.stop();server.join();}} shutdown{server};
    auto stub=wire::Cluster::NewStub(transport_detail::channel_for(server.endpoint(),false,true));
    std::vector<std::shared_ptr<grpc::ClientContext>> contexts;
    std::vector<std::future<grpc::Status>> calls;
    std::future<void> stopping;
    const auto unblock=[&]{{std::lock_guard<std::mutex> lock(mutex);release=true;}changed.notify_all();};
    struct Release {std::function<void()> action;~Release(){action();}} cleanup{unblock};
    const auto call=[&] {
        auto context=std::make_shared<grpc::ClientContext>();
        context->set_deadline(std::chrono::system_clock::now()+10s);contexts.push_back(context);
        calls.push_back(std::async(std::launch::async,[&,context] {
            wire::HeartbeatReportRequest request;wire::Ack response;
            const auto status=stub->HeartbeatReport(context.get(),request,&response);
            if(status.error_code()==grpc::StatusCode::RESOURCE_EXHAUSTED)++rejected;
            return status;
        }));
    };
    call();wait_for([&]{return entered==1;});
    for(unsigned i=0;i<3;++i)call();
    wait_for([&]{return rejected==1;});
    grpc::ClientContext lifecycle;lifecycle.set_deadline(std::chrono::system_clock::now()+1s);
    wire::TaskStatusUpdatesRequest request;wire::Ack response;
    check(stub->TaskStatusUpdates(&lifecycle,request,&response).ok(),"heartbeat overload blocked lifecycle work");
    size_t cancelled=0;
    for(size_t i=1;i<calls.size();++i)if(calls[i].wait_for(0ms)!=std::future_status::ready) {
        contexts[i]->TryCancel();cancelled=i;break;
    }
    check(cancelled>0,"heartbeat queue did not retain bounded pending work");
    check(calls[cancelled].get().error_code()==grpc::StatusCode::CANCELLED,"queued heartbeat cancellation changed status");
    std::promise<void> stop_started;auto started=stop_started.get_future();
    stopping=std::async(std::launch::async,[&]{stop_started.set_value();server.stop();server.join();});
    started.wait();
    check(stopping.wait_for(30ms)==std::future_status::timeout && !finished,
        "server join returned before its heartbeat handler exited");
    unblock();stopping.get();
    for(auto &result:calls)if(result.valid())(void)result.get();
    check(entered==1 && finished==1 && rejected==1 && !server.connection_stats().active,
        "shutdown ran a cancelled heartbeat or failed to drain the heartbeat pool");
    std::cout<<"HEARTBEAT_POOL running=1 queued=2 rejected=1 lifecycle_progress=1 cancelled_queued=1 shutdown_drained=1\n";
}
void channel_cache_contracts(const Endpoint &endpoint,const std::string &incarnation) {
    check(rpc_channel_cache_capacity()==128,"default channel cache capacity changed");
    configure_rpc_channel_cache(2);
    auto retained=transport_detail::channel_for(endpoint);
    auto transport = transport_detail::stub_for(endpoint);
    check(transport == transport_detail::stub_for(endpoint), "control stub was recreated");
    auto worker = transport_detail::channel_slot_for(endpoint)->stub<wire::Worker::Stub>();
    check(transport == transport_detail::stub_for(endpoint) &&
        worker == transport_detail::channel_slot_for(endpoint)->stub<wire::Worker::Stub>(),
        "different generated services displaced one another");
    check(transport != transport_detail::stub_for(endpoint, true), "data and control reused the same stub");
    (void)transport_detail::channel_for({"127.0.0.1",1});
    check(transport_detail::channel_for(endpoint)!=retained,"channel cache did not evict least recently used entry");
    check(transport != transport_detail::stub_for(endpoint), "retired stub escaped into a new channel");
    grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+3s);
    wire::HealthResponse identity;
    check(transport->Health(&context,wire::Empty{},&identity).ok() && identity.incarnation()==incarnation,
        "eviction invalidated a retained channel");
    // A hit must promote the entry, independently of clock resolution.
    configure_rpc_channel_cache(3);
    const Endpoint cache_peer{"127.0.0.1",2};
    auto control=transport_detail::channel_for(cache_peer);
    auto data=transport_detail::channel_for(cache_peer,true);
    auto lifecycle=transport_detail::channel_for(cache_peer,false,true);
    check(control!=data && control!=lifecycle && data!=lifecycle,"channel domains shared a cache entry");
    check(transport_detail::channel_for(cache_peer)==control,"cache hit replaced channel");
    (void)transport_detail::channel_for({"127.0.0.1",3});
    check(transport_detail::channel_for(cache_peer,false,true)==lifecycle &&
        transport_detail::channel_for(cache_peer)==control,"hit did not protect recent channels");
    check(transport_detail::channel_for(cache_peer,true)!=data,"hit failed to promote channel before eviction");
    // Shrinking immediately trims unowned entries; the newest entry survives.
    configure_rpc_channel_cache(1);
    auto current=transport_detail::channel_for(cache_peer,true);
    check(current==transport_detail::channel_for(cache_peer,true),"shrinking invalidated a hit");
    auto replacement_channel=transport_detail::channel_for({"127.0.0.1",4});
    check(replacement_channel==transport_detail::channel_for({"127.0.0.1",4}),"capacity-one cache lost newest entry");
    // Raise capacity before probing so probes cannot hide incomplete trimming.
    configure_rpc_channel_cache(3);
    check(transport_detail::channel_for(cache_peer)!=control &&
        transport_detail::channel_for(cache_peer,false,true)!=lifecycle,
        "shrinking left excess old entries cached");
    configure_rpc_channel_cache(1);
    check(current!=transport_detail::channel_for(cache_peer,true),"shrinking failed to evict old entries on miss");
    configure_rpc_channel_cache(128);
    bool invalid_capacity=false;
    try {configure_rpc_channel_cache(0);}catch(const std::invalid_argument &){invalid_capacity=true;}
    check(invalid_capacity && rpc_channel_cache_capacity()==128,"invalid cache capacity changed configuration");
}
void channel_cache_lookup_cost() {
    for(const unsigned count:{128u,1024u,4096u}) {
        configure_rpc_channel_cache(1);
        (void)transport_detail::channel_for({"127.0.0.1",9});
        configure_rpc_channel_cache(count);
        std::vector<Endpoint> peers;std::vector<std::shared_ptr<grpc::Channel>> expected;
        for(unsigned i=0;i<count;++i) {
            peers.push_back({"127.0.0.1",static_cast<uint16_t>(10000+i)});
            expected.push_back(transport_detail::channel_for(peers.back()));
        }
        // Channels are constructed before timing. All timed operations are
        // cache hits with the same key sequence; no RPC/connect is requested.
        for(unsigned sample=0;sample<6;++sample) {
            const auto began=std::chrono::steady_clock::now();
            for(unsigned visit=0;visit<65536;++visit) {
                const auto index=(visit*97u)%count;
                check(transport_detail::channel_for(peers[index])==expected[index],"cache hit replaced a retained channel");
            }
            const auto elapsed=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-began).count();
            std::cout<<"CHANNEL_CACHE_HITS entries="<<count<<" visits=65536 warmup="<<(sample==0)
                <<" sample="<<sample<<" elapsed_us="<<elapsed<<'\n';
        }
        expected.clear();configure_rpc_channel_cache(1);
        (void)transport_detail::channel_for({"127.0.0.1",9});
    }
    configure_rpc_channel_cache(128);
}
class NotificationService : public wire::Cluster::CallbackService {
    NetworkServer &server_;
public:
    explicit NotificationService(NetworkServer &server):server_(server){server.add_service(this);}
    grpc::ServerUnaryReactor *TaskStatusUpdates(grpc::CallbackServerContext *context,
        const wire::TaskStatusUpdatesRequest *request,wire::Ack *response) override {
        return server_.dispatch(context,[=] {
            check(request->updates_size()==3,"notification batch changed");
            for(const auto &update:request->updates()) {
                const auto id=protobuf::from_wire(update.identity());
                rpc_task_trace_link(update.trace_parent(),id.query_id,id.stage_id,id.task_id,id.attempt_id,update.state());
            }
            response->set_state("accepted");
        },RpcDispatch::Lifecycle);
    }
};
class HeldService : public wire::Worker::CallbackService {
    struct Pending { grpc::ServerUnaryReactor *reactor; wire::Ack *response; };
    std::mutex mutex_;
    std::vector<Pending> pending_;
public:
    grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,
        const wire::QueryRequest *, wire::Ack *response) override {
        auto *reactor = context->DefaultReactor();
        std::lock_guard<std::mutex> lock(mutex_); pending_.push_back({reactor, response}); return reactor;
    }
    grpc::ServerUnaryReactor *CancelTask(grpc::CallbackServerContext *context,
        const wire::TaskRequest *, wire::Ack *response) override {
        auto *reactor = context->DefaultReactor(); response->set_state("accepted"); reactor->Finish(grpc::Status::OK); return reactor;
    }
    size_t pending() { std::lock_guard<std::mutex> lock(mutex_); return pending_.size(); }
    void release() {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto &call : pending_) { call.response->set_state("done"); call.reactor->Finish(grpc::Status::OK); }
        pending_.clear();
    }
};
std::future<std::string> async_held_call(const Endpoint &endpoint, int timeout = 10000) {
    auto reply = std::make_shared<std::promise<std::string>>();
    auto result = reply->get_future();
    invoke_rpc_async<wire::Ack, wire::Worker::Stub>(endpoint, timeout, wire::QueryRequest{},
        [](auto &stub, auto *context, auto *request, auto *response, auto done) {
            stub.async()->CloseQuery(context, request, response, std::move(done));
        }, [reply](wire::Ack response, std::exception_ptr error) {
            if (error) reply->set_exception(error); else reply->set_value(response.state());
        });
    return result;
}
void asynchronous_isolation(const fs::path &root, const Endpoint &healthy) {
    HeldService held;
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "async");
    server.add_service(&held); server.start();
    std::vector<std::future<std::string>> pending;
    try {
        std::weak_ptr<wire::Worker::Stub> held_stub =
            transport_detail::channel_slot_for(server.endpoint())->stub<wire::Worker::Stub>();
        for (unsigned i = 0; i < 128; ++i) pending.push_back(async_held_call(server.endpoint()));
        wait_for([&] { return held.pending() == 128; });
        bool busy = false;
        try { (void)async_held_call(server.endpoint()); } catch (const WorkerBusy &) { busy = true; }
        check(busy, "per-peer admission did not reject before send");
        check(RpcClient(healthy).health().size() > 0, "slow peer exhausted unrelated peer admission");
        auto reply = std::make_shared<std::promise<std::string>>(); auto result = reply->get_future();
        invoke_rpc_async<wire::Ack, wire::Worker::Stub>(server.endpoint(), 1000, wire::TaskRequest{},
            [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                stub.async()->CancelTask(context, request, response, std::move(done));
            }, [reply](wire::Ack response, std::exception_ptr error) {
                if (error) reply->set_exception(error); else reply->set_value(response.state());
            }, transport_detail::RpcClass::Lifecycle);
        check(result.get() == "accepted", "ordinary calls blocked lifecycle stream/admission");
        check((invoke_rpc<wire::Ack, wire::Worker::Stub>(server.endpoint(), 1000, wire::TaskRequest{},
            &wire::Worker::Stub::CancelTask, transport_detail::RpcClass::Lifecycle).state() == "accepted"),
            "synchronous lifecycle adapter used ordinary admission");
        auto lifecycle = transport_detail::channel_slot_for(server.endpoint(), false, true)->stub<wire::Worker::Stub>();
        check(lifecycle != held_stub.lock(), "lifecycle and control shared a stub");
        const auto capacity = rpc_channel_cache_capacity();
        configure_rpc_channel_cache(1);
        configure_rpc_channel_cache(capacity);
        check(!held_stub.expired() &&
            held_stub.lock() != transport_detail::channel_slot_for(server.endpoint())->stub<wire::Worker::Stub>(),
            "eviction failed to isolate an in-flight callback stub from its replacement");
        held.release();
        for (auto &reply : pending) check(reply.get() == "done", "async responses changed");
        wait_for([&] { return held_stub.expired(); });
        // Keep cold connection setup outside the short deadline check below.
        check(RpcClient(server.endpoint(), 3000).health() == server.incarnation(),
            "replacement control channel reached the wrong server");
        auto expired = async_held_call(server.endpoint(), 50);
        wait_for([&] { return held.pending() == 1; });
        bool timeout = false;
        try { expired.get(); } catch (const NetworkError &) { timeout = true; }
        check(timeout, "async deadline did not complete");
        held.release();
        auto next = async_held_call(server.endpoint());
        wait_for([&] { return held.pending() == 1; }); held.release();
        check(next.get() == "done", "deadline leaked admission");
    } catch (...) { held.release(); server.stop(); server.join(); throw; }
    server.stop(); server.join();
    std::vector<std::shared_ptr<void>> permits;
    for (uint16_t peer = 1; peer <= 32; ++peer)
        for (unsigned i = 0; i < 128; ++i)
            permits.push_back(transport_detail::admit_rpc({"budget-fixture", peer}, transport_detail::RpcClass::Control));
    bool full = false;
    try { (void)transport_detail::admit_rpc({"budget-fixture", 33}, transport_detail::RpcClass::Control); }
    catch (const WorkerBusy &) { full = true; }
    check(full, "process-wide admission did not bound cross-peer calls");
    auto lifecycle = transport_detail::admit_rpc({"budget-fixture", 33}, transport_detail::RpcClass::Lifecycle);
    permits.clear();
    check(bool(transport_detail::admit_rpc({"budget-fixture", 33}, transport_detail::RpcClass::Control)),
        "released cross-peer permits were not reusable");
}
}
int main(int argc,char **argv) {
    const auto root = fs::temp_directory_path() / ("lemo-grpc-" + std::to_string(getpid()));
    try {
        if(argc==4 && std::string(argv[1])=="--artifact-server-child") {
            const fs::path directory=argv[2];const auto port=std::stoul(argv[3]);check(port<=65535,"invalid child port");
            NetworkServer artifact_server({"127.0.0.1",static_cast<uint16_t>(port)},"127.0.0.1",directory);artifact_server.start();artifact_server.publish("source",directory/"source.bin");
            {std::ofstream ready(directory/"ready.tmp");ready<<artifact_server.endpoint().str()<<' '<<artifact_server.incarnation()<<'\n';}fs::rename(directory/"ready.tmp",directory/"ready");
            const auto deadline=std::chrono::steady_clock::now()+30s;
            while(!fs::exists(directory/"stop")){check(std::chrono::steady_clock::now()<deadline,"child stop IPC expired");std::this_thread::sleep_for(1ms);}
            artifact_server.stop();artifact_server.join();return 0;
        }
        fs::create_directories(root);
        if(argc==2 && std::string(argv[1])=="--artifact-cross-process-only") {
            Endpoint fixed;std::set<std::string> incarnations;
            const auto contents=[](const fs::path &path){std::ifstream in(path,std::ios::binary);return std::string(std::istreambuf_iterator<char>(in),{});};
            for(unsigned ordinal=0;ordinal<16;++ordinal){
                const auto directory=root/("process-"+std::to_string(ordinal));fs::create_directories(directory);
                const std::string payload(1329,static_cast<char>('A'+ordinal));{std::ofstream out(directory/"source.bin",std::ios::binary);out.write(payload.data(),payload.size());}
                const auto executable=fs::absolute(argv[0]).string();std::vector<std::string> args{executable,"--artifact-server-child",directory.string(),std::to_string(ordinal?fixed.port:0)};
                std::vector<char *> arguments;for(auto &arg:args)arguments.push_back(arg.data());arguments.push_back(nullptr);
                posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
                const auto log=directory/"child.log";posix_spawn_file_actions_addopen(&actions,STDOUT_FILENO,log.c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);posix_spawn_file_actions_adddup2(&actions,STDOUT_FILENO,STDERR_FILENO);
                pid_t pid=-1;const int status=posix_spawn(&pid,executable.c_str(),&actions,nullptr,arguments.data(),environ);posix_spawn_file_actions_destroy(&actions);check(status==0,"cannot spawn artifact_server child");
                struct Child {pid_t pid;~Child(){if(pid>0){kill(pid,SIGKILL);int status;waitpid(pid,&status,0);}}} child{pid};
                const char *phase="readiness";
                try {
                    wait_for([&]{return fs::exists(directory/"ready");});std::ifstream ready(directory/"ready");std::string endpoint,incarnation;check(bool(ready>>endpoint>>incarnation),"invalid child readiness IPC");
                    const auto address=Endpoint::parse(endpoint);if(!ordinal)fixed=address;check(address.str()==fixed.str(),"cross-process endpoint changed");check(incarnations.insert(incarnation).second,"child incarnation repeated");
                    // Readiness is file IPC; no health/metadata RPC primes the cached data channel.
                    phase="download";RpcClient client(address,3000);client.download("source",payload.size(),directory/"download.bin");check(contents(directory/"download.bin")==payload,"cross-process download reached retired incarnation");
                    phase="health_after_download";check(client.health()==incarnation,"cross-process control identity differs");
                    {std::ofstream stop(directory/"stop");stop<<"stop\n";}
                    phase="stop_join";int exit_status=0;wait_for([&]{const auto result=waitpid(child.pid,&exit_status,WNOHANG);if(result==child.pid){child.pid=-1;return true;}check(result==0,"child wait failed");return false;});
                    check(WIFEXITED(exit_status) && WEXITSTATUS(exit_status)==0,"artifact_server child failed");
                } catch(const std::exception &error){throw std::runtime_error("cross-process artifact_server phase="+std::string(phase)+" ordinal="+std::to_string(ordinal)+" endpoint="+fixed.str()+" child_log="+log.string()+" "+error.what());}
            }
            check(incarnations.size()==16,"cross-process incarnation coverage differs");
            std::cout<<"PASS cross-process artifact_server fixed_endpoint="<<fixed.str()<<" incarnations=16 bytes=1329 timeout_ms=3000 download_first=1\n";fs::remove_all(root);return 0;
        }
        if(argc==2 && std::string(argv[1])=="--artifact-churn-only") {
            {
                NetworkServer mapped({"127.0.0.1",0},"127.0.0.1",root/"mapped");mapped.start();
                const auto file=root/"mapped-bytes";{std::ofstream out(file);out<<"prefixABgapCDEtail";}
                const auto parts=std::make_shared<const std::vector<FileSegment>>(std::vector<FileSegment>{{0,6,2},{2,11,3}});
                mapped.publish_segments({{"mapped",file,0,5,{}, {},parts}});
                FixtureClient(mapped.endpoint()).download("mapped",5,root/"mapped-result");
                {std::ifstream in(root/"mapped-result");std::string value;in>>value;check(value=="ABCDE","scattered artifact download included gaps");}
                auto local=mapped.acquire_local_artifact("mapped",5);
                check(local && local->segments==parts && !mapped.erase_artifacts("mapped"),"scattered artifact did not retain its reader/index");
                local.reset();check(mapped.erase_artifacts("mapped"),"scattered artifact reader did not drain");
                for(const auto &invalid:std::vector<std::vector<FileSegment>>{{{0,6,2},{3,11,3}},{{0,600,5}}}) {
                    bool rejected=false;
                    try{mapped.publish_segments({{"invalid",file,0,5,{}, {},std::make_shared<const std::vector<FileSegment>>(invalid)}});}
                    catch(const std::exception &){rejected=true;}
                    check(rejected,"invalid scattered artifact index was admitted");
                }
            }
            std::set<std::string> endpoints;Endpoint reused;unsigned iterations=0;
            const auto contents=[](const fs::path &path){std::ifstream in(path,std::ios::binary);return std::string(std::istreambuf_iterator<char>(in),{});};
            while(endpoints.size()<160 && iterations<512){
                const auto ordinal=iterations++;const auto directory=root/("artifact_server-"+std::to_string(ordinal));
                NetworkServer artifact_server({"127.0.0.1",0},"127.0.0.1",directory);artifact_server.start();
                if(!ordinal)reused=artifact_server.endpoint();endpoints.insert(artifact_server.endpoint().str());
                std::string payload(1329,static_cast<char>('a'+ordinal%26));payload.replace(0,std::to_string(ordinal).size(),std::to_string(ordinal));
                const auto source=root/("source-"+std::to_string(ordinal)),download=root/("download-"+std::to_string(ordinal));
                {std::ofstream out(source,std::ios::binary);out.write(payload.data(),payload.size());}
                artifact_server.publish("source",source);RpcClient client(artifact_server.endpoint(),3000);
                try{client.download("source",payload.size(),download);check(contents(download)==payload,"churn artifact content differs");check(client.health()==artifact_server.incarnation(),"churn incarnation differs");}
                catch(const std::exception &error){throw std::runtime_error("artifact_server churn ordinal="+std::to_string(ordinal)+" unique="+std::to_string(endpoints.size())+" endpoint="+artifact_server.endpoint().str()+" "+error.what());}
                artifact_server.stop();artifact_server.join();
            }
            check(endpoints.size()==160,"churn did not cross distinct endpoint cache threshold");
            RpcClient cached(reused,3000);
            for(unsigned incarnation=0;incarnation<16;++incarnation){
                NetworkServer artifact_server(reused,reused.host,root/("fixed-"+std::to_string(incarnation)));artifact_server.start();
                const auto source=root/("fixed-source-"+std::to_string(incarnation)),download=root/("fixed-download-"+std::to_string(incarnation));
                const std::string payload(1329,static_cast<char>('A'+incarnation));{std::ofstream out(source,std::ios::binary);out.write(payload.data(),payload.size());}
                artifact_server.publish("source",source);
                try{cached.download("source",payload.size(),download);check(contents(download)==payload,"fixed-port artifact reached retired incarnation");check(cached.health()==artifact_server.incarnation(),"fixed-port control reached retired incarnation");}
                catch(const std::exception &error){throw std::runtime_error("fixed artifact_server incarnation="+std::to_string(incarnation)+" endpoint="+reused.str()+" "+error.what());}
                artifact_server.stop();artifact_server.join();
            }
            std::cout<<"PASS artifact_server churn unique="<<endpoints.size()<<" iterations="<<iterations<<" fixed_incarnations=16 timeout_ms=3000\n";
            fs::remove_all(root);return 0;
        }
        if(argc==2 && std::string(argv[1])=="--endpoint-reuse-only") {
            NetworkServer first({"127.0.0.1",0},"127.0.0.1",root/"first");first.start();
            const auto endpoint=first.endpoint();
            check(RpcClient(endpoint,3000).health()==first.incarnation(),"first endpoint identity differs");
            const auto original=root/"original.bin",updated=root/"replacement.bin";
            {std::ofstream out(original);out<<"first";}
            {std::ofstream out(updated);out<<"second";}
            first.publish("identity",original);
            RpcClient client(endpoint,3000);
            client.download("identity",5,root/"before.bin");
            bool rejected=false;
            try{NetworkServer second(endpoint,endpoint.host,root/"second");second.start();}
            catch(const std::exception &){rejected=true;}
            check(rejected,"two live server incarnations accepted the same endpoint");
            check(client.health()==first.incarnation(),"failed duplicate bind changed original control route");
            client.download("identity",5,root/"after.bin");
            const auto contents=[](const fs::path &path){std::ifstream in(path);return std::string(std::istreambuf_iterator<char>(in),{});};
            check(contents(root/"before.bin")=="first" && contents(root/"after.bin")=="first",
                "failed duplicate bind changed original artifact route");
            first.stop();first.join();
            NetworkServer replacement(endpoint,endpoint.host,root/"replacement");replacement.publish("identity",updated);replacement.start();
            check(client.health()==replacement.incarnation(),"cached control channel routed to retired incarnation");
            client.download("identity",6,root/"new.bin");
            check(contents(root/"new.bin")=="second","cached data channel routed to retired incarnation");
            replacement.stop();replacement.join();fs::remove_all(root);return 0;
        }
        if(argc==2 && std::string(argv[1])=="--lifecycle-burst-only") {
            lifecycle_burst_contract(root/"lifecycle-burst");
            heartbeat_overload_and_shutdown(root/"heartbeat-stop");fs::remove_all(root);return 0;
        }
        if(argc==2 && std::string(argv[1])=="--channel-cache-only") {
            NetworkServer server({"127.0.0.1",0},"127.0.0.1",root/"cache");server.start();
            struct Shutdown {NetworkServer &server;~Shutdown(){server.stop();server.join();}} shutdown{server};
            channel_cache_contracts(server.endpoint(),server.incarnation());
            channel_cache_lookup_cost();server.stop();server.join();fs::remove_all(root);return 0;
        }
        check(argc==1,"unknown transport test arguments");
        membership_inventory_identity(root/"membership-identity");
        work_pool_startup_contracts();
        download_cancellation_contracts(root);
        download_timeout_contracts(root);
        std::ostringstream trace;
        struct TraceCapture {
            std::streambuf *previous;
            explicit TraceCapture(std::streambuf *buffer) : previous(std::clog.rdbuf(buffer)) {}
            ~TraceCapture() { std::clog.rdbuf(previous); }
        } capture(trace.rdbuf());
        setenv("LEMO_QUERY_TRACE_ENABLED", "1", 1);
        std::atomic<unsigned> mutations{0}, held{0}, busy{0};
        std::mutex gate_mutex; std::condition_variable gate; bool release = false;
        auto server = std::make_unique<NetworkServer>(Endpoint{"127.0.0.1", 0}, "127.0.0.1", root / "server");
        auto echo = std::make_unique<test_rpc::EchoService>(*server,
            [&](const std::string &value) {
                if (value == "mutate") { ++mutations; std::this_thread::sleep_for(150ms); }
                if (value == "hold") {
                    ++held; std::unique_lock<std::mutex> lock(gate_mutex);
                    gate.wait(lock, [&] { return release; });
                }
                return value;
            });
        NotificationService notifications(*server);
        server->start();
        const auto endpoint = server->endpoint();
        {
            unsetenv("LEMO_QUERY_TRACE_ENABLED");
            check(new_rpc_trace_parent().empty(),"disabled trace allocated an identity");
            const auto before=trace.str().size();
            check(RpcClient(endpoint,3000).health()==server->incarnation(),"disabled tracing changed RPC");
            drain_logging();check(trace.str().size()==before,"disabled RPC emitted trace");
            setenv("LEMO_QUERY_TRACE_ENABLED","1",1);
            const auto parent=new_rpc_trace_parent();
            check(valid_rpc_trace_parent(parent) && !valid_rpc_trace_parent("malformed"),"traceparent validation");
            RpcTraceContext scope(parent);
            check(RpcClient(endpoint,3000).health()==server->incarnation(),"traced health failed");
        }
        {
            const auto parent=new_rpc_trace_parent();
            // A request remains sampled when the receiving process default is off.
            unsetenv("LEMO_QUERY_TRACE_ENABLED");
            check(!lemo_query_trace_enabled(),"trace default unexpectedly enabled");
            {
                RpcTraceContext on(parent);
                check(lemo_query_trace_enabled(),"request sampling ignored with process trace off");
                check(RpcClient(endpoint,3000).health()==server->incarnation(),"request-scoped trace RPC failed");
                {
                    RpcTraceContext off(std::string{});
                    check(!lemo_query_trace_enabled() && current_rpc_trace_parent().empty(),"nested off scope leaked parent");
                }
                check(current_rpc_trace_parent()==parent,"nested trace decision not restored");
            }
            check(!lemo_query_trace_enabled(),"trace scope leaked after completion");
            std::vector<std::future<void>> scoped;
            for (unsigned i=0;i<8;++i) scoped.push_back(std::async(std::launch::async,[&,i] {
                {
                    RpcTraceContext scope(i%2 ? parent : std::string{});
                    for(unsigned j=0;j<8;++j) {
                        check(bool(lemo_query_trace_enabled())==bool(i%2),"concurrent sampling decisions crossed");
                        check(RpcClient(endpoint,3000).health()==server->incarnation(),"concurrent traced/untraced RPC failed");
                    }
                }
                check(!lemo_query_trace_enabled(),"helper retained completed trace context");
            }));
            for(auto &work:scoped)work.get();
            setenv("LEMO_QUERY_TRACE_ENABLED","1",1);
            {
                RpcTraceContext off(std::string{});
                drain_logging();
                const auto before=trace.str().size();
                check(RpcClient(endpoint,3000).health()==server->incarnation(),"explicit off RPC failed");
                drain_logging();check(trace.str().size()==before,"process default overrode explicit off request");
            }
        }
        {
            const auto first=new_rpc_trace_parent(),second=new_rpc_trace_parent();
            RpcTraceContext context(first);
            RpcTaskTraceLinks links({{first,"batch-query-a",1,2,0,"succeeded"},{second,"batch-query-b",3,4,1,"failed"}});
            wire::TaskStatusUpdatesRequest request;
            for(const auto &update:std::vector<TaskStatusUpdate>{{1,{"batch-query-a",1,2,0},"succeeded",first},
                {2,{"batch-query-b",3,4,1},"failed",second},{3,{"legacy-query",0,0,0},"succeeded","invalid"}})
                *request.add_updates()=protobuf::to_wire(update);
            check(invoke_rpc<wire::Ack,wire::Cluster::Stub>(endpoint,3000,request,&wire::Cluster::Stub::TaskStatusUpdates).state()=="accepted",
                "diagnostic context changed notification acceptance");
        }
        channel_cache_contracts(endpoint,server->incarnation());
        const auto before_serial = server->connection_stats().requests;
        const auto serial_started = std::chrono::steady_clock::now();
        std::cerr << "START 60000 serial RPCs\n";
        for (unsigned i = 0; i < 60000; ++i)
            check(FixtureClient(endpoint).health() == server->incarnation(), "health changed");
        check(server->connection_stats().requests == before_serial+60000, "serial calls lost");
        std::cerr << "PASS 60000 serial RPCs ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - serial_started).count() << '\n';
        asynchronous_isolation(root, endpoint);
        std::vector<std::future<void>> callers;
        for (unsigned i = 0; i < 16; ++i) callers.push_back(std::async(std::launch::async, [&, i] {
            for (unsigned j = 0; j < 100; ++j) {
                const auto text = std::to_string(i) + ":" + std::to_string(j);
                check(FixtureClient(endpoint, 3000).service(text) == text, "concurrent responses crossed");
            }
        }));
        for (auto &future : callers) future.get();
        bool expired = false;
        const auto begin = std::chrono::steady_clock::now();
        try { FixtureClient(endpoint, 40).service("mutate"); } catch (const NetworkError &) { expired = true; }
        check(expired && std::chrono::steady_clock::now() - begin < 1s, "deadline not enforced");
        wait_for([&] { return mutations.load() == 1 && server->connection_stats().active == 0; });
        check(FixtureClient(endpoint).service("next") == "next" && mutations == 1, "unknown result replayed");
        callers.clear();
        for (unsigned i = 0; i < 40; ++i) callers.push_back(std::async(std::launch::async, [&] {
            try { check(FixtureClient(endpoint, 3000).service("hold") == "hold", "queued call changed"); }
            catch (const WorkerBusy &) { ++busy; }
        }));
        try { wait_for([&] { return held.load() == 6 && busy.load() > 0; }); }
        catch (...) {
            { std::lock_guard<std::mutex> lock(gate_mutex); release = true; }
            gate.notify_all(); throw;
        }
        auto cancellation=lemo::invoke_rpc<wire::Ack,wire::Worker::Stub>(endpoint,500,wire::TaskRequest{},&wire::Worker::Stub::CancelTask);
        check(cancellation.state()=="accepted","ordinary queue starvation blocked lifecycle RPC");
        { std::lock_guard<std::mutex> lock(gate_mutex); release = true; }
        gate.notify_all();
        for (auto &future : callers) future.get();
        check(busy > 0 && held <= 38, "dispatch queue was not bounded");
        const auto source = root / "source";
        { std::ofstream out(source); out << std::string(200000, 'x'); }
        auto payload_context=std::make_shared<LogContext>();
        payload_context->request_id="transport-request";payload_context->query_id="transport-query";
        payload_context->master_session="master-session";payload_context->stage_id=0;
        payload_context->task_id=0;payload_context->attempt_id=0;payload_context->stage_round=7;
        server->publish("payload", source,payload_context);
        FixtureClient(endpoint, 3000).download("payload", 200000, root / "download");
        check(fs::file_size(root / "download") == 200000, "artifact changed");
        check(!has_download_staging(root), "successful download leaked its staging file");
        const auto competing=root/"competing-download";
        bool created=false,publication_rejected=false;
        try {
            RpcClient(endpoint,3000).download("payload",200000,competing,{},[&](const char *,size_t) {
                if(!created) {std::ofstream out(competing);out<<"owner";created=true;}
            });
        } catch(const NetworkError &) {throw std::runtime_error("publication conflict became a remote failure");}
        catch(const std::exception &) {publication_rejected=true;}
        std::ifstream competing_input(competing);
        const std::string competing_bytes((std::istreambuf_iterator<char>(competing_input)),{});
        check(created && publication_rejected && competing_bytes=="owner",
            "download overwrote a destination created during transfer");
        const auto read_text=[](const fs::path &path) {
            std::ifstream in(path);return std::string((std::istreambuf_iterator<char>(in)),{});
        };
        const auto winner=root/"winner-source",shared=root/"shared-download";
        {std::ofstream out(winner);out<<"winner";}server->publish("winner",winner);
        bool nested=false,shared_rejected=false;
        try {
            RpcClient(endpoint,3000).download("payload",200000,shared,{},[&](const char *,size_t) {
                if(!nested) {nested=true;RpcClient(endpoint,3000).download("winner",6,shared);}
            });
        } catch(const NetworkError &) {throw std::runtime_error("shared destination conflict became a remote failure");}
        catch(const std::exception &) {shared_rejected=true;}
        check(nested && shared_rejected && read_text(shared)=="winner",
            "competing downloads shared staging or overwrote the winner");
        for(const bool symlink : {false,true}) {
            const auto target=root/(symlink?"stale-link-target":"stale-file-target");
            const auto stale=fs::path(target.string()+".download");
            if(symlink)fs::create_symlink(winner,stale);
            else {std::ofstream out(stale);out<<"owner";}
            RpcClient(endpoint,3000).download("payload",200000,target);
            check(fs::file_size(target)==200000 && read_text(winner)=="winner" &&
                (symlink?fs::is_symlink(stale):read_text(stale)=="owner"),
                "download changed a staging path it did not own");
        }
        const auto dangling=root/"dangling-download";
        fs::create_symlink(root/"absent-download-target",dangling);
        bool dangling_rejected=false;
        try {RpcClient(endpoint,3000).download("payload",200000,dangling);}
        catch(const NetworkError &) {throw std::runtime_error("dangling destination became a remote failure");}
        catch(const std::exception &) {dangling_rejected=true;}
        check(dangling_rejected && fs::is_symlink(dangling),"download replaced a dangling destination symlink");
        const auto unavailable = [&](const std::string &key) {
            bool rejected=false;
            try {FixtureClient(endpoint).download(key,200000,root/(key+"-download"));}
            catch (const NetworkError &error) {
                const std::string detail=error.what();
                rejected=detail.find("unknown or retired artifact")!=std::string::npos;
                check(detail.find("endpoint=\""+endpoint.str()+"\"")!=std::string::npos &&
                    detail.find("key=\""+key+"\"")!=std::string::npos &&
                    detail.find("expected=200000 received=0 statuscode=5 watchdog_expired=0")!=std::string::npos &&
                    detail.find("peer=")!=std::string::npos &&
                    detail.find("debug=")!=std::string::npos,"artifact failure lost route/status/progress context");
            }
            check(!fs::exists(root/(key+"-download")) && !has_download_staging(root),
                "failed contextual download leaked a temporary file");
            check(rejected,"failed publication exposed an artifact");
        };
        bool rejected=false;
        try {server->publish_batch({{"batch-conflict",source},{"payload",source}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch overwrote an existing artifact");unavailable("batch-conflict");
        rejected=false;
        try {server->publish_batch({{"batch-missing",source},{"batch-last",root/"missing"}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch accepted a missing later file");unavailable("batch-missing");
        rejected=false;
        try {server->publish_batch({{"batch-duplicate",source},{"batch-duplicate",source}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch accepted duplicate keys");unavailable("batch-duplicate");
        server->publish_batch({{"batch-first",source},{"batch-second",source},{"batch",source},{"batch0-other",source}});
        for (const auto &key : {"payload","batch-first","batch-second"}) {
            FixtureClient(endpoint).download(key,200000,root/(std::string(key)+"-verified"));
            check(fs::file_size(root/(std::string(key)+"-verified"))==200000,"batch changed existing or new artifact");
        }
        check(server->erase_artifacts("batch-"),"batch artifacts did not retire");
        unavailable("batch-first");unavailable("batch-second");
        for(const auto &key:{"batch","batch0-other"}) {
            FixtureClient(endpoint).download(key,200000,root/(std::string(key)+"-outside-prefix"));
            check(fs::file_size(root/(std::string(key)+"-outside-prefix"))==200000,"prefix cleanup removed a neighboring key");
        }
        for (unsigned i = 0; i < 128; ++i) {
            FixtureClient(endpoint, 3000).download("payload", 200000, root / "repeated");
            check(fs::file_size(root / "repeated") == 200000, "repeated download changed bytes");
            fs::remove(root / "repeated");
        }
        {
            // Exercise the trace fallback deliberately. RpcClient now always
            // drains Finish, so its cancellation is no longer an abandoned RPC.
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now()+3s);
            wire::ArtifactRequest request;request.set_key("payload");request.set_expected_bytes(200000);
            auto reader=transport_detail::stub_for(endpoint,true)->Download(&context,request);
            wire::ArtifactChunk chunk;
            check(reader->Read(&chunk),"abandoned trace fixture did not establish a stream");
            context.TryCancel(); // This raw fixture intentionally omits Finish.
        }
        unsigned checks = 0; bool cancelled = false;
        try { FixtureClient(endpoint, 3000).download("payload", 200000, root / "cancelled",
            [&] { if (++checks == 3) throw std::runtime_error("cancel"); }); }
        catch (const std::runtime_error &) { cancelled = true; }
        check(cancelled && !fs::exists(root / "cancelled") && !has_download_staging(root), "partial artifact leaked");
        bool local_failure = false;
        try { FixtureClient(endpoint).download("payload", 200000, source); }
        catch (const NetworkError &) { throw std::runtime_error("local destination error became remote failure"); }
        catch (const std::runtime_error &) { local_failure = true; }
        check(local_failure, "existing local destination was overwritten");
        bool mismatch = false;
        try { FixtureClient(endpoint, 3000).download("payload", 1, root / "wrong-size"); }
        catch (const NetworkError &error) { mismatch = std::string(error.what()).find("artifact size mismatch") != std::string::npos; }
        check(mismatch && !has_download_staging(root), "size mismatch accepted");
        check(!has_download_staging(root),"download leaked its private staging file");
        // ManagedBuffer has the same atomic visibility, bounded read and
        // revoke/drain contract as file-backed artifacts (Spark v4.0.1).
        {
            std::string payload(200000,'m');payload[33]='\0';payload.back()='z';
            auto reservation=std::make_shared<int>(1);std::weak_ptr<int> resident=reservation;
            auto memory=std::make_shared<MemoryManagedBuffer>(payload,reservation);reservation.reset();
            server->publish_buffer("memory",memory);
            RpcClient(endpoint).download("memory",payload.size(),root/"memory-copy");
            {std::ifstream in(root/"memory-copy",std::ios::binary);
             check(std::string((std::istreambuf_iterator<char>(in)),{})==payload,"managed download changed bytes");}
            auto lease=server->acquire_local_artifact("memory",payload.size());
            check(lease && lease->file.empty() && lease->buffer,"managed local reader required a file");
            char tail=0;lease->buffer->read(payload.size()-1,&tail,1);
            check(tail=='z',"managed bounded local read changed bytes");
            bool outside=false;
            try{lease->buffer->read(UINT64_MAX,&tail,1);}catch(const std::out_of_range &){outside=true;}
            check(outside,"managed reader accepted overflow offset");
            bool invalid=false;
            try{server->publish_segments({{"managed-invisible",{},0,payload.size(),{}, {},{},memory},
                                         {"managed-invalid",{},0,1,{}, {},{},memory}});}
            catch(const std::exception &){invalid=true;}
            check(invalid,"managed batch accepted invalid length");unavailable("managed-invisible");
            server->publish_segments({{"mixed-memory",{},0,payload.size(),{}, {},{},memory},
                                      {"mixed-file",source,0,5}});
            uint64_t mixed_bytes=0;
            RpcClient(endpoint).read_artifact("mixed-memory",payload.size(),[&](const char *,size_t n){mixed_bytes+=n;});
            check(mixed_bytes==payload.size(),"mixed publication lost managed payload");
            auto mixed=server->acquire_local_artifact("mixed-file",5);
            check(mixed && !mixed->buffer && !mixed->file.empty(),"mixed publication changed file storage");
            mixed.reset();wait_for([&]{return server->erase_artifacts("mixed-");});
            memory.reset();check(!resident.expired(),"managed residency released before readers");
            check(!server->erase_artifacts("memory"),"managed artifact ignored local reader");
            unavailable("memory");
            lease->buffer->read(payload.size()-1,&tail,1);
            check(tail=='z',"revocation invalidated an admitted managed reader");
            lease.reset();wait_for([&]{return server->erase_artifacts("memory");});
            check(resident.expired(),"managed artifact leaked residency after drain");
            server->publish_buffer("memory-empty",std::make_shared<MemoryManagedBuffer>(std::string{}));
            RpcClient(endpoint).download("memory-empty",0,root/"memory-empty");
            check(fs::file_size(root/"memory-empty")==0,"empty managed artifact changed size");
            wait_for([&]{return server->erase_artifacts("memory-empty");});
        }
        const auto container = root / "container";
        { std::ofstream out(container, std::ios::binary); out << "PREFIX" << std::string(140000, 'b') << "SUFFIX"; }
        bool invalid_batch = false;
        try { server->publish_segments({{"segment-not-visible",container,6,140000},
            {"segment-invalid",container,UINT64_MAX,1}}); }
        catch (const std::exception &) { invalid_batch = true; }
        check(invalid_batch,"invalid segment batch accepted"); unavailable("segment-not-visible");
        invalid_batch = false;
        try { server->publish_segments({{"segment-not-visible",container,6,140000},
            {"payload",container,6,140000}}); }
        catch (const std::exception &) { invalid_batch = true; }
        check(invalid_batch,"conflicting segment batch accepted"); unavailable("segment-not-visible");
        server->publish_segments({{"middle",container,6,140000},{"empty-segment",container,140012,0}});
        RpcClient(server->endpoint()).download("middle", 140000, root / "middle");
        { std::ifstream in(root / "middle", std::ios::binary);
          const std::string bytes((std::istreambuf_iterator<char>(in)), {});
          check(bytes == std::string(140000,'b'), "segment download exposed neighboring payloads"); }
        RpcClient(server->endpoint()).download("empty-segment", 0, root / "empty-segment");
        check(fs::file_size(root / "empty-segment") == 0, "empty segment changed size");
        for (const auto &bounds : {std::pair<uint64_t,uint64_t>{140013,0}, {6,140007}, {UINT64_MAX,2}}) {
            bool invalid = false;
            try { server->publish_segment("invalid", container, bounds.first, bounds.second); }
            catch (const std::exception &) { invalid = true; }
            check(invalid, "invalid segment registration accepted");
        }
        checks = 0; cancelled = false;
        try { RpcClient(server->endpoint()).download("middle", 140000, root / "cancelled-segment",
            [&] { if (++checks == 3) throw std::runtime_error("cancel"); }); }
        catch (const std::runtime_error &) { cancelled = true; }
        check(cancelled && !has_download_staging(root), "cancelled segment leaked staging");
        fs::resize_file(container, 10);
        bool segment_unavailable = false;
        try { RpcClient(server->endpoint()).download("middle", 140000, root / "truncated-segment"); }
        catch (const std::exception &) { segment_unavailable = true; }
        check(segment_unavailable && !fs::exists(root / "truncated-segment"), "truncated container served partial block");
        wait_for([&] { return server->erase_artifacts("middle"); });
        segment_unavailable = false;
        try { RpcClient(server->endpoint()).download("middle", 140000, root / "retired-segment"); }
        catch (const std::exception &) { segment_unavailable = true; }
        check(segment_unavailable, "retired segment remained readable");
        // Four stalled data streams must not occupy the control dispatch pool.
        const auto sparse = root / "sparse";
        { std::ofstream out(sparse); out.seekp(512LL * 1024 * 1024 - 1); out.put('\0'); }
        server->publish("sparse", sparse);
        auto stub = wire::Transport::NewStub(grpc::CreateChannel(endpoint.str(), grpc::InsecureChannelCredentials()));
        std::vector<std::unique_ptr<grpc::ClientContext>> contexts;
        std::vector<std::unique_ptr<grpc::ClientReader<wire::ArtifactChunk>>> readers;
        for (unsigned i = 0; i < 4; ++i) {
            contexts.push_back(std::make_unique<grpc::ClientContext>());
            contexts.back()->set_deadline(std::chrono::system_clock::now() + 10s);
            wire::ArtifactRequest request; request.set_key("sparse"); request.set_expected_bytes(512ULL * 1024 * 1024);
            readers.push_back(stub->Download(contexts.back().get(), request));
            wire::ArtifactChunk chunk;
            check(readers.back()->Read(&chunk), "file stream did not start");
        }
        check(!server->erase_artifacts("sparse"), "active file readers ignored");
        check(FixtureClient(endpoint, 500).health() == server->incarnation(), "data blocked control traffic");
        for (auto &context : contexts) context->TryCancel();
        for (auto &reader : readers) check(!reader->Finish().ok(), "cancelled stream succeeded");
        wait_for([&] { return server->connection_stats().active_files == 0; });
        check(server->erase_artifacts("sparse"), "file readers failed to drain");
        std::cerr << "PASS concurrency, deadlines, admission, file isolation and cancellation\n";
        // join must also drain artifact-owner callbacks before its caller can
        // destroy that owner's state (gRPC OnDone alone is insufficient).
        {
            std::promise<void> entered, release_cleanup;
            auto entered_future = entered.get_future();
            auto release_future = release_cleanup.get_future().share();
            NetworkServer closing({"127.0.0.1", 0}, "127.0.0.1", root / "closing");
            closing.set_artifact_drained_handler([&](const std::string &) {
                entered.set_value(); release_future.wait();
            });
            closing.publish("held", sparse); closing.start();
            auto closing_stub = wire::Transport::NewStub(grpc::CreateChannel(closing.endpoint().str(), grpc::InsecureChannelCredentials()));
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + 10s);
            wire::ArtifactRequest request; request.set_key("held"); request.set_expected_bytes(512ULL * 1024 * 1024);
            auto reader = closing_stub->Download(&context, request);
            wire::ArtifactChunk chunk;
            check(reader->Read(&chunk) && !closing.erase_artifacts("held"), "closing stream did not hold artifact");
            auto shutdown = std::async(std::launch::async, [&] { closing.stop(); closing.join(); });
            try {
                check(entered_future.wait_for(3s) == std::future_status::ready, "cleanup callback did not start");
                check(shutdown.wait_for(30ms) == std::future_status::timeout, "join returned before owner cleanup");
            } catch (...) { release_cleanup.set_value(); shutdown.wait(); throw; }
            release_cleanup.set_value(); shutdown.get();
            check(!reader->Finish().ok() && closing.connection_stats().active_files == 0, "shutdown did not drain stream");
        }
        std::cerr << "PASS shutdown owner cleanup barrier\n";
        // Reconnection preserves the new process incarnation without implicit business replay.
        stub.reset(); echo.reset(); server.reset();
        NetworkServer replacement(endpoint, endpoint.host, root / "replacement"); replacement.start();
        check(FixtureClient(endpoint, 3000).health() == replacement.incarnation(), "channel failed to reconnect");
        replacement.stop(); replacement.join();
        drain_logging();
        std::istringstream trace_lines(trace.str());std::string trace_line;
        std::map<std::string,std::string> clients;
        std::vector<std::pair<std::string,std::string>> servers;
        std::set<std::string> server_ids;
        bool deadline_seen=false,stream_seen=false,unobserved_seen=false;
        std::vector<std::string> task_links;
        const auto field=[](const std::string &line,const std::string &name) {
            const auto key="\""+name+"\":\"";
            const auto begin=line.find(key);
            if(begin==std::string::npos)return std::string{};
            const auto first=begin+key.size(),end=line.find('"',first);
            return end==std::string::npos?std::string{}:line.substr(first,end-first);
        };
        while(std::getline(trace_lines,trace_line)) {
            if(field(trace_line,"event")=="rpc_task_link")task_links.push_back(trace_line);
            if(field(trace_line,"event")!="rpc_span")continue;
            const auto identity=field(trace_line,"span_id"),trace_id=field(trace_line,"trace_id");
            check(identity.size()==16 && trace_id.size()==32,"RPC trace identity malformed");
            if(field(trace_line,"side")=="CLIENT")check(clients.emplace(identity,trace_id).second,"duplicate client terminal span");
            else {servers.push_back({field(trace_line,"parent_span_id"),trace_id});server_ids.insert(identity);}
            unobserved_seen|=trace_line.find("\"status_observed\":0")!=std::string::npos;
            deadline_seen|=trace_line.find("\"grpc_status\":4")!=std::string::npos;
            stream_seen|=field(trace_line,"method")=="/lemo.wire.Transport/Download";
        }
        unsigned paired=0;
        for(const auto &server:servers)if(clients.count(server.first)) {
            check(clients.at(server.first)==server.second,"RPC client/server trace mismatch");++paired;
        }
        std::set<std::string> linked_traces,linked_queries;
        for(const auto &link:task_links) {
            linked_traces.insert(field(link,"linked_trace_id"));linked_queries.insert(field(link,"query_id"));
            const auto id=field(link,"span_id");
            check(clients.count(id) || server_ids.count(id),
                "batch notification link has no RPC context");
        }
        check(task_links.size()==4 && linked_traces.size()==2 && linked_queries==std::set<std::string>{"batch-query-a","batch-query-b"},
            "batch notification merged different traces or accepted malformed context");
        check(paired>0 && deadline_seen && stream_seen && unobserved_seen,"RPC trace missing pairing, deadline or stream lifecycle");
        fs::remove_all(root);
        std::cout << "PASS gRPC unary/concurrency/deadline/unknown-result/file-isolation/cancellation/restart\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << " root=" << root << '\n'; return 1;
    }
}
