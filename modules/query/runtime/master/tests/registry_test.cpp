#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/worker_inventory_fixture.hpp"
#include "../../../../../tests/native_resource_fixture.hpp"
#include "../../../../../tests/rpc_fixture.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/master/fifo_queue.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include "lemo/executor/executor.hpp"
#include "../../../../../tests/worker_commands_fixture.hpp"
#include "../../../../cluster/worker/src/resource_publication.hpp"
#include <algorithm>
#include <fstream>
#include <cstdlib>
#include <optional>
#include <filesystem>
#include <iostream>
#include <thread>
#include <mutex>
#include <sstream>
#include <iomanip>
#include <future>
#include <unistd.h>

namespace fs=std::filesystem;
using namespace lemo;
void check(bool ok,const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action) { try { action(); } catch (const std::exception &) { return; } throw std::runtime_error("invalid action accepted"); }
void read_drain_observers(const fs::path &root) {
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    class DrainFixture final : public wire::Worker::CallbackService {
        NetworkServer &server_;
    public:
        std::atomic<int> calls{0},generation{1};std::atomic<bool> closed{false};
        explicit DrainFixture(NetworkServer &s):server_(s) {s.add_service(this);}
        grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *c,const wire::QueryRequest *q,wire::Ack *r) override {
            return server_.dispatch(c,[this,q,r] {
                ++calls;
                if(q->incarnation()!=(generation.load()==1?"old":"new"))throw std::invalid_argument("incarnation mismatch");
                r->set_state(closed.load()?"closed":"draining");
            });
        }
    } fixture(server);
    server.start();
    {
        ClusterRegistry registry(500,100);SchedulingWorker worker;worker.endpoint=server.endpoint();worker.incarnation="old";
        std::atomic<int> confirmed{0};registry.watch_query_drain(worker,"read-scope",[&] {++confirmed;});
        auto wait_calls=[&](int minimum) {
            const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(fixture.calls.load()<minimum) {check(std::chrono::steady_clock::now()<until,"drain observer deadline");std::this_thread::sleep_for(std::chrono::milliseconds(5));}
        };
        wait_calls(1);check(!confirmed.load(),"draining Worker released a read scope");
        fixture.generation=2;fixture.closed=true;wait_calls(2);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        check(!confirmed.load() && registry.members().empty(),"replacement/nonmembership confirmed an old Worker close");
        fixture.generation=1;
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(!confirmed.load()) {check(std::chrono::steady_clock::now()<until,"old Worker close not observed");std::this_thread::sleep_for(std::chrono::milliseconds(5));}
        check(confirmed.load()==1,"close observer delivered more than once");
        std::atomic<int> acknowledgements{0};
        registry.watch_query_drain(worker,"read-scope-retry",[&] {
            if(++acknowledgements==1)throw std::runtime_error("journal acknowledgement unavailable");
        });
        const auto retry_until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(acknowledgements.load()<2) {
            check(std::chrono::steady_clock::now()<retry_until,"failed drain acknowledgement was lost");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

    }
    server.stop();server.join();
}
// Hold actual RPC replies without occupying a server dispatch thread. The default
// reactor remains owned by gRPC until Finish, including after client cancellation.
void asynchronous_registry_closes(const fs::path &root) {
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    class CloseFixture final : public wire::Worker::CallbackService {
        struct Held {grpc::ServerUnaryReactor *reactor;wire::Ack *reply;};
        std::mutex mutex_;std::vector<Held> held_;bool automatic_=false;
    public:
        std::atomic<unsigned> calls{0};
        explicit CloseFixture(NetworkServer &server){server.add_service(this);}
        ~CloseFixture(){release_all();}
        grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,
            const wire::QueryRequest *,wire::Ack *reply) override {
            auto *reactor=context->DefaultReactor();
            std::lock_guard<std::mutex> lock(mutex_);++calls;
            if(automatic_){reply->set_state("closed");reactor->Finish(grpc::Status::OK);}
            else held_.push_back({reactor,reply});
            return reactor;
        }
        void release_one() {
            std::lock_guard<std::mutex> lock(mutex_);
            check(!held_.empty(),"no pending close reply");
            // Complete the newest RPC while the oldest requests remain unknown.
            auto held=held_.back();held_.pop_back();
            held.reply->set_state("closed");held.reactor->Finish(grpc::Status::OK);
        }
        void release_all() {
            std::lock_guard<std::mutex> lock(mutex_);automatic_=true;
            for(auto held:held_){held.reply->set_state("closed");held.reactor->Finish(grpc::Status::OK);}
            held_.clear();
        }
    } fixture(server);
    server.start();
    const auto await=[](auto predicate,const char *message) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(4);
        while(!predicate()) {check(std::chrono::steady_clock::now()<deadline,message);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));}
    };
    SchedulingWorker worker;worker.endpoint=server.endpoint();worker.incarnation="old";
    std::atomic<unsigned> confirmed{0};
    {
        WorkerInventory inventory;inventory.worker_id="bounded-worker";inventory.duckdb_version="v2.0.0";
        inventory.hash_semantics="duckdb_hash_2_0_0";
        inventory.slots=2;inventory.threads=2;inventory.memory_bytes=1024;
        ClusterRegistry registry(60000,20000,[&](const Endpoint &,const std::string &){return inventory;});
        const auto registration=registry.register_worker(inventory.worker_id,"old",server.endpoint());
        auto hooks=registry.scheduling();const auto node=hooks.discover().at(0);
        check(registry.heartbeat_report(inventory.worker_id,"old",registration,inventory),"bounded initial report");
        check(hooks.reserve(node,{"capacity",0,0,0}),"bounded initial reservation");
        hooks.finish_query(node,"capacity",false);
        await([&]{return fixture.calls.load()==1;},"capacity cleanup did not launch");
        for(unsigned i=0;i<11;++i)registry.watch_query_drain(worker,"bounded-"+std::to_string(i),[&]{++confirmed;});
        await([&]{return fixture.calls.load()>=8;},"async close did not fill bounded window");
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        check(fixture.calls==8 && confirmed==0 && registry.members()[0].reserved==1,
            "pending RPC exceeded bound or released unknown capacity/read scope");
        fixture.release_one();
        await([&]{return fixture.calls.load()>=9 && confirmed.load()==1;},"ready reply waited behind older close RPCs");
        check(fixture.calls==9,"one completion admitted more than one queued RPC");
        fixture.release_all();
        await([&]{return confirmed.load()==11 && registry.members()[0].reserved==0;},
            "queued capacity/read close confirmations did not converge");
    }
    server.stop();server.join();
}
void registry_close_stop(const fs::path &root) {
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    class StopFixture final : public wire::Worker::CallbackService {
        std::mutex mutex_;std::vector<grpc::ServerUnaryReactor *> held_;
    public:
        std::atomic<unsigned> calls{0};
        explicit StopFixture(NetworkServer &server){server.add_service(this);}
        ~StopFixture(){release();}
        grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,
            const wire::QueryRequest *,wire::Ack *) override {
            auto *reactor=context->DefaultReactor();std::lock_guard<std::mutex> lock(mutex_);
            held_.push_back(reactor);++calls;return reactor;
        }
        void release(){std::lock_guard<std::mutex> lock(mutex_);
            for(auto *reactor:held_)reactor->Finish(grpc::Status(grpc::StatusCode::CANCELLED,"fixture done"));held_.clear();}
    } fixture(server);
    server.start();std::atomic<unsigned> confirmed{0};
    auto registry=std::make_unique<ClusterRegistry>(60000,20000);
    SchedulingWorker worker;worker.endpoint=server.endpoint();worker.incarnation="old";
    for(unsigned i=0;i<12;++i)registry->watch_query_drain(worker,"stop-"+std::to_string(i),[&]{++confirmed;});
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(4);
    while(fixture.calls<8){check(std::chrono::steady_clock::now()<deadline,"stop fixture did not fill window");
        std::this_thread::sleep_for(std::chrono::milliseconds(2));}
    auto stopped=std::async(std::launch::async,[&]{registry.reset();});
    const bool promptly=stopped.wait_for(std::chrono::seconds(4))==std::future_status::ready;
    fixture.release();stopped.get();
    check(promptly && fixture.calls==8 && confirmed==0,"stop waited for RPC deadline, launched queued close or confirmed cancellation");
    server.stop();server.join();
}
void member_channel_ownership() {
    const auto capacity=rpc_channel_cache_capacity();
    struct Restore {size_t capacity;~Restore(){configure_rpc_channel_cache(capacity);}} restore{capacity};
    configure_rpc_channel_cache(1);
    const auto churn=[] {
        for(unsigned i=0;i<4;++i)(void)transport_detail::channel_for({"registry-transient-"+std::to_string(i),1});
    };
    const Endpoint endpoint{"registry-owned-peer",1};
    std::weak_ptr<grpc::Channel> retained;
    {
        ClusterRegistry registry(500,100,[](const Endpoint &,const std::string &) {
            WorkerInventory value;value.worker_id="channel-owner";value.duckdb_version="v2.0.0";
            value.hash_semantics="duckdb_hash_2_0_0";value.resource_revision=1;
            value.slots=value.resource_config.slots;value.threads=value.resource_config.threads;
            value.memory_bytes=value.resource_config.memory_bytes;return value;
        });
        registry.register_worker("channel-owner","first",endpoint);
        retained=transport_detail::channel_for(endpoint);
        churn();check(retained.lock()==transport_detail::channel_for(endpoint),"live member lost retained channel");
        registry.register_worker("channel-owner","replacement",endpoint);
        registry.drain("channel-owner",true);churn();
        check(retained.lock()==transport_detail::channel_for(endpoint),"replacement or drain retired live peer channel");
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        while(registry.members().front().state!="lost") {
            check(std::chrono::steady_clock::now()<deadline,"member channel expiry fixture deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        churn();check(retained.expired(),"expired member retained channel in lost history");
        registry.register_worker("channel-owner","reentry",endpoint);
        retained=transport_detail::channel_for(endpoint);churn();
        check(!retained.expired(),"reentered member did not retain channel");
    }
    churn();check(retained.expired(),"Registry destruction leaked peer ownership");
    std::weak_ptr<grpc::Channel> rejected;
    {
        ClusterRegistry registry(500,100,[&](const Endpoint &peer,const std::string &) {
            rejected=transport_detail::channel_for(peer);
            WorkerInventory value;value.worker_id="wrong-worker";return value;
        });
        rejects([&]{registry.register_worker("channel-owner","rejected",endpoint);});
        churn();check(rejected.expired(),"failed registration leaked provisional channel owner");
    }
}
void stale_resource_inventory(const fs::path &root) {
    WorkerInventory old;
    old.worker_id="ordered-resource-worker";old.duckdb_version="v2.0.0";
    old.hash_semantics="duckdb_hash_2_0_0";old.resource_revision=1;old.snapshot_sequence=10;
    old.slots=old.resource_config.slots;old.threads=old.resource_config.threads;
    old.memory_bytes=old.resource_config.memory_bytes;
    NetworkServer source({"127.0.0.1",0},"127.0.0.1",root);
    class InventoryFixture final : public wire::Worker::CallbackService {
        NetworkServer &server_;const WorkerInventory &inventory_;
    public:
        InventoryFixture(NetworkServer &server,const WorkerInventory &inventory):server_(server),inventory_(inventory) {server.add_service(this);}
        ~InventoryFixture() {server_.stop();server_.join();}
        grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *context,
            const wire::WorkerSession *request,wire::WorkerInventory *response) override {
            return server_.dispatch(context,[this,request,response] {
                check(request->incarnation()==server_.incarnation(),"wrong inventory incarnation");
                *response=protobuf::to_wire(inventory_);
            });
        }
    } fixture(source,old);
    source.start();
    for(const bool reverse : {false,true}) {
        ClusterRegistry registry(60000,1000);
        const auto registration=registry.register_worker(old.worker_id,source.incarnation(),source.endpoint());
        auto hooks=registry.scheduling();const auto node=hooks.discover().at(0);
        const TaskIdentity task{"ordered-resources",0,0,0};
        check(hooks.reserve(node,task),"ordered resource fixture could not reserve");
        auto newer=old;newer.snapshot_sequence=20;newer.resource_revision=2;
        ++newer.slots;newer.resource_config.slots=newer.slots;newer.resource_ready=false;
        newer.active_attempts={remote_task_key(task)};
        check(registry.heartbeat_report(old.worker_id,source.incarnation(),registration,newer),"new resource report rejected");
        uint64_t revision=0;check(bool(hooks.membership_snapshot(revision)),"resource snapshot unavailable");
        if(reverse)registry.heartbeat(old.worker_id,source.incarnation(),registration);
        else check(registry.heartbeat_report(old.worker_id,source.incarnation(),registration,old),"old resource report rejected");
        const auto member=registry.members().at(0);
        check(member.inventory.snapshot_sequence==20 && member.inventory.resource_revision==2 &&
            member.worker.slots==newer.slots && member.state=="updating" && member.reserved==1 && member.occupied==1 &&
            !hooks.membership_snapshot(revision),"stale resources changed current capacity, readiness or reservations");
        auto invalid=old;invalid.snapshot_sequence=21;
        rejects([&] {registry.heartbeat_report(old.worker_id,source.incarnation(),registration,invalid);});
        auto changed_archive=old;changed_archive.result_archive_protocol=1;
        rejects([&] {registry.heartbeat_report(old.worker_id,source.incarnation(),registration,changed_archive);});
        auto incompatible=old;--incompatible.task_protocol;
        rejects([&] {registry.heartbeat_report(old.worker_id,source.incarnation(),registration,incompatible);});
    }
    source.stop();source.join();
}
void inventory_capabilities(const fs::path &root) {
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    class InventoryFixture final : public wire::Worker::CallbackService {
        NetworkServer &server_;
        std::mutex mutex_;
        wire::WorkerInventory inventory_;
    public:
        explicit InventoryFixture(NetworkServer &server) : server_(server) { server_.add_service(this); }
        ~InventoryFixture() { server_.stop(); server_.join(); }
        void set_inventory(const wire::WorkerInventory &inventory) {
            std::lock_guard<std::mutex> lock(mutex_);
            inventory_ = inventory;
        }
        grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *context,
            const wire::WorkerSession *request, wire::WorkerInventory *response) override {
            return server_.dispatch(context,[this,request,response] {
                check(request->incarnation()==server_.incarnation(),"wrong inventory incarnation");
                std::lock_guard<std::mutex> lock(mutex_);
                *response = inventory_;
            });
        }
    } fixture(server);

    WorkerInventory worker;
    worker.worker_id = "cap-worker";
    worker.duckdb_version = "v2.0.0";
    worker.task_protocol = lemo::current_task_protocol;
    worker.remote_protocol = 10;
    worker.hash_semantics = "duckdb_hash_2_0_0";
    worker.slots = worker.resource_config.slots;
    worker.threads = worker.resource_config.threads;
    worker.memory_bytes = worker.resource_config.memory_bytes;
    worker.resource_revision = 1;
    const auto baseline = protobuf::to_wire(worker);
    fixture.set_inventory(baseline);
    server.start();
    const auto incarnation = server.incarnation();
    NetworkClient client(server.endpoint(),1000);

    const auto legacy = client.inventory(incarnation);
    check(legacy.result_lease_protocol==0 && legacy.task_status_protocol==0 && legacy.snapshot_sequence==0,
        "inventory inferred capabilities or observation order from omitted fields");

    auto reply = baseline;
    reply.set_result_root_sha256("truncated");
    fixture.set_inventory(reply);
    rejects([&] { client.inventory(incarnation); });
    reply.set_result_root_sha256(std::string(64, 'a'));
    reply.set_result_lease_protocol(1);
    reply.set_task_status_protocol(1);
    reply.set_snapshot_sequence(17);
    fixture.set_inventory(reply);
    const auto advertised = client.inventory(incarnation);
    check(advertised.result_root_sha256==std::string(64, 'a') && advertised.result_lease_protocol==1 && advertised.task_status_protocol==1 &&
        advertised.snapshot_sequence==17,"inventory lost advertised capabilities or observation order");

    reply.set_task_status_protocol(2);
    fixture.set_inventory(reply);
    rejects([&] { client.inventory(incarnation); });

    reply = baseline;
    reply.set_registration_protocol(1);
    fixture.set_inventory(reply);
    rejects([&] { client.inventory(incarnation); });

    ClusterRegistry registry(60000,1000);
    const auto reject_registration = [&](const wire::WorkerInventory &incompatible) {
        fixture.set_inventory(incompatible);
        // The client must accept the Inventory before Registry checks compatibility.
        (void)client.inventory(incarnation);
        rejects([&] { registry.register_worker(worker.worker_id,incarnation,server.endpoint()); });
    };
    reply = baseline;
    reply.set_task_protocol(2);
    reject_registration(reply);
    reply = baseline;
    reply.set_task_protocol(4);
    reject_registration(reply);
    reply = baseline;
    reply.set_duckdb_version("v1.4.3");
    reject_registration(reply);
    reply = baseline;
    reply.set_hash_semantics("duckdb_hash_1_4_3");
    reject_registration(reply);
    reply = baseline;
    reply.set_remote_protocol(9);
    reject_registration(reply);

    auto registered = baseline;
    registered.set_result_lease_protocol(1);
    fixture.set_inventory(registered);
    const auto registration = registry.register_worker(worker.worker_id,incarnation,server.endpoint());
    registry.heartbeat(worker.worker_id,incarnation,registration);

    reply = registered;
    reply.set_task_protocol(6);
    fixture.set_inventory(reply);
    rejects([&] { registry.heartbeat(worker.worker_id,incarnation,registration); });
    reply = registered;
    reply.set_result_lease_protocol(2);
    fixture.set_inventory(reply);
    rejects([&] { registry.heartbeat(worker.worker_id,incarnation,registration); });
}
void result_capability_snapshot() {
    WorkerInventory inventory;
    inventory.worker_id="lease-capability";inventory.duckdb_version="v2.0.0";
    inventory.hash_semantics="duckdb_hash_2_0_0";inventory.result_lease_protocol=2;
    ClusterRegistry registry(60000,500,[&](const auto &,const auto &){return inventory;},std::string(64,'a'));
    const Endpoint endpoint{"127.0.0.1",1};
    rejects([&] { registry.register_worker(inventory.worker_id,"first",endpoint); });
    inventory.result_root_sha256=std::string(64,'b');
    rejects([&] { registry.register_worker(inventory.worker_id,"first",endpoint); });
    check(registry.members().empty(),"misconfigured result storage admitted a Worker");
    inventory.result_root_sha256=std::string(64,'a');
    const auto registration=registry.register_worker(inventory.worker_id,"first",endpoint);
    auto changed=inventory;
    changed.result_root_sha256.clear();
    rejects([&] { registry.heartbeat_report(inventory.worker_id,"first",registration,changed); });
    auto hooks=registry.scheduling();
    auto discovery=hooks;discovery.membership_snapshot={};
    NetworkSchedulerBackend snapshots(500,hooks),fallback(500,discovery);
    snapshots.initialize();fallback.initialize();
    const auto check_current=[&](auto &backend,const char *incarnation,uint32_t protocol) {
        const auto found=std::find_if(backend.workers().begin(),backend.workers().end(),[&](const auto &node) {
            return node.alive && node.schedulable && node.incarnation==incarnation;
        });
        check(found!=backend.workers().end() && found->descriptor().result_lease_protocol==protocol,
            "backend lost the registration result capability");
    };
    check(hooks.discover().at(0).result_lease_protocol==2,"discovery lost result lease capability");
    check_current(snapshots,"first",2);check_current(fallback,"first",2);
    inventory.result_lease_protocol=0;
    rejects([&]{registry.heartbeat_report(inventory.worker_id,"first",registration,inventory);});
    check(hooks.discover().at(0).result_lease_protocol==2,"rejected inventory changed result capability");
    // A replacement at the same endpoint must not inherit the old capability.
    const auto next=registry.register_worker(inventory.worker_id,"second",endpoint);
    check(next!=registration && !hooks.valid({endpoint,"first",registration,inventory.slots}),
        "replacement did not fence the previous registration");
    snapshots.refresh();fallback.refresh();
    check_current(snapshots,"second",0);check_current(fallback,"second",0);
    check(registry.heartbeat_report(inventory.worker_id,"second",next,inventory),"replacement capability report rejected");
    snapshots.refresh();fallback.refresh();
    check_current(snapshots,"second",0);check_current(fallback,"second",0);
}
void reported_membership(const fs::path &root) {
    const auto previous_failure_limit=lemo::get_environment("LEMO_WORKER_HEARTBEAT_MAX_FAILURES");
    const std::optional<std::string> previous_limit=previous_failure_limit ? std::optional<std::string>{previous_failure_limit} : std::nullopt;
    struct RestoreLimit {
        std::optional<std::string> previous;
        ~RestoreLimit() {if(previous)setenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES",previous->c_str(),1);else unsetenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES");}
    } restore_limit{previous_limit};
    setenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES","2",1);

    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
    ClusterRegistry registry(500,1000);
    std::atomic<unsigned> registrations{0},reports{0};
    std::atomic<bool> drop_ack{true},outage{false};
    NetworkServer master({"127.0.0.1",0},"127.0.0.1",root/"master");
    ClusterFixture rpc_master(master,[&](const std::string &request) {
        if (request.find(" register_with_lease ")!=std::string::npos) ++registrations;
        if (outage) throw NetworkError("fixture temporary control-plane outage");
        std::string response;check(handle_membership_request(registry,request,response),"membership command unhandled");
        if (request.find(" heartbeat_report ")!=std::string::npos) {
            ++reports;
            if (drop_ack.exchange(false)) throw NetworkError("fixture lost heartbeat ACK");
        }
        return response;
    });master.start();
    {
        WorkerRegistration registration(master.endpoint(),worker,50);
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while (reports<3) {
            check(std::chrono::steady_clock::now()<deadline,"reported heartbeat retry deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        check(registrations==1,"lost heartbeat ACK discarded a live registration");
        const auto original=registry.members().at(0).worker.registration;
        outage=true;
        const auto fenced=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!worker.inventory_value().installed_registration.empty()) {
            check(std::chrono::steady_clock::now()<fenced,"Worker waited for Master recovery before retiring failed heartbeats");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        // The Master has not recovered and has not sent a reregister response.
        outage=false;
        const auto recovered=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while (registrations<2 || registry.members().at(0).worker.registration==original) {
            check(std::chrono::steady_clock::now()<recovered,"membership did not recover from explicit expiry");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        check(registrations<8,"outage caused an unbounded registration storm");
        const auto members=registry.members();const auto node=members.at(0).worker;
        check(node.registration==registry.register_worker(worker.worker_id(),worker.incarnation(),worker.endpoint()),"duplicate registration changed lease");
        auto inventory=worker.inventory_value();
        auto broken=inventory;broken.resource_revision=0;
        // A malformed newer observation must fail; older resource versions are
        // deliberately ignored under the observation-order contract.
        broken.snapshot_sequence=UINT64_MAX;
        rejects([&]{registry.heartbeat_report(worker.worker_id(),worker.incarnation(),node.registration,broken);});
        registry.drain(worker.worker_id(),true);
        check(registry.heartbeat_report(worker.worker_id(),worker.incarnation(),node.registration,inventory) && registry.members()[0].state=="draining",
            "report bypassed drain");
    }
}
void cleanup_isolation(const fs::path &root) {
    std::atomic<bool> entered{false},release{false};
    std::atomic<unsigned> inventories{0},closed{0};
    NetworkServer fixture({"127.0.0.1",0},"127.0.0.1",root);
    const std::string wire="LEMO_WORKER_INVENTORY 1 \"cleanup-worker\" \"v2.0.0\" " + std::to_string(lemo::current_task_protocol) + " 10 \"duckdb_hash_2_0_0\" 2 4 64000000 0";
    WorkerFixture rpc_fixture(fixture,[&](uint8_t command,const std::string &) {
        if (command==worker_rpc::inventory_command) { ++inventories;return RpcResponse{0,wire}; }
        check(command==worker_rpc::close_query_command,"unexpected cleanup fixture command");entered=true;
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while (!release && std::chrono::steady_clock::now()<deadline) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ++closed;return RpcResponse{0,"closed"};
    });fixture.start();
    ClusterRegistry registry(500,1000);const auto registration=registry.register_worker("cleanup-worker","incarnation",fixture.endpoint());
    auto hooks=registry.scheduling();const auto node=hooks.discover().at(0);
    auto inventory=test_fixture::decode_fixture_worker_inventory(wire);
    check(registry.heartbeat_report("cleanup-worker","incarnation",registration,inventory),"initial report rejected");
    check(hooks.reserve(node,{"cleanup",0,0,0}),"cleanup reservation failed");
    hooks.finish_query(node,"cleanup",false);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
    while (!entered) {check(std::chrono::steady_clock::now()<deadline,"background cleanup did not start");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    try {
        for (unsigned i=0;i<8;++i) {
            check(registry.heartbeat_report("cleanup-worker","incarnation",registration,inventory),"blocked cleanup expired a healthy member");
            check(hooks.valid(node) && registry.members()[0].reserved==1,"unknown close prematurely released reservation");
            std::this_thread::sleep_for(std::chrono::milliseconds(80));
        }
        check(inventories==1,"report performed reverse inventory RPC");
        // Queue a burst while the first close is in flight. All replies are
        // confirmed, so clearing the backlog must not take one second per query.
        for (unsigned i=0;i<16;++i) hooks.finish_query(node,"cleanup-backlog-"+std::to_string(i),false);
    } catch (...) {release=true;throw;}
    release=true;
    const auto finish=std::chrono::steady_clock::now()+std::chrono::seconds(2);
    while (closed<17 || registry.members()[0].reserved) {
        check(registry.heartbeat_report("cleanup-worker","incarnation",registration,inventory),"cleanup backlog expired healthy member");
        check(std::chrono::steady_clock::now()<finish,"confirmed cleanup backlog delayed capacity reclamation");
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    // Expiry releases the endpoint index, but keeps the old generation fenced.
    std::this_thread::sleep_for(std::chrono::milliseconds(530));
    check(!registry.heartbeat_report("cleanup-worker","incarnation",registration,inventory) && !hooks.valid(node),"expired generation was revived by a report");
    check(!hooks.accept(node,[]{throw std::runtime_error("stale publication ran");}),"expired output selected");
    const auto next=registry.register_worker("cleanup-worker","incarnation",fixture.endpoint());
    check(next!=registration && !registry.heartbeat_report("cleanup-worker","incarnation",registration,inventory),"old heartbeat revived replacement");
}
void worker_status_outbox(const fs::path &root) {
    std::atomic<unsigned> notifications{0};
    std::mutex notice_mutex;
    std::vector<TaskStatusUpdate> notices;
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root);
    worker.set_cluster_registration("status-generation");worker.confirm_resource_revision(worker.resource_revision(),"status-generation");
    worker.set_task_status_callback([&](const TaskStatusUpdate &update){
        std::lock_guard<std::mutex> lock(notice_mutex);notices.push_back(update);++notifications;
    });worker.start();
    const auto notified = [&](const TaskStatusUpdate &expected) {
        std::lock_guard<std::mutex> lock(notice_mutex);
        return std::any_of(notices.begin(),notices.end(),[&](const auto &notice) {
            return notice.sequence==expected.sequence && notice.identity==expected.identity && notice.state==expected.state;
        });
    };
    const auto wait=[&](const auto &predicate) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(!predicate()){check(std::chrono::steady_clock::now()<deadline,"Worker status outbox deadline");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    };
    RemoteTask task;task.registration="status-generation";task.spec.identity={"status-outbox",0,0,0};
    const LogicalSchema schema{{1,"value",{},false}};
    const auto workload = [&](int64_t rows) {
        TaskSpec spec;spec.identity=task.spec.identity;spec.output_directory="/ignored";
        spec.native_fragment=test::resource_fragment_fixture(rows);
        spec.output_ports={{0,OutputLayout::Single,1,0,0}};spec.table_output=TableOutput{0,schema};
        return spec;
    };
    task.spec=workload(1000000000);
    NetworkClient client(worker.endpoint(),1000);client.submit(worker.incarnation(),task);
    wait([&]{const auto pending=worker.task_status_updates(task.registration);return !pending.empty() && pending[0].state=="running";});
    const auto running=worker.task_status_updates(task.registration);
    check(running.size()==1 && running[0].state=="running" && notifications>=2,"Worker did not actively notify running state");
    check(notified(running[0]),"running callback lost its actual Attempt identity, sequence or state");
    const auto retained=worker.task_status_updates(task.registration);
    check(retained.size()==1 && retained[0].sequence==running[0].sequence && retained[0].identity==running[0].identity &&
        retained[0].state==running[0].state,"unacknowledged update was not retained");
    client.cancel(worker.incarnation(),task.spec.identity);
    wait([&]{const auto pending=worker.task_status_updates(task.registration);return !pending.empty() && pending[0].state=="cancelled";});
    const auto terminal=worker.task_status_updates(task.registration);
    check(notified(terminal[0]),"terminal callback lost its actual Attempt identity, sequence or state");
    check(terminal.size()==1 && terminal[0].sequence>running[0].sequence,"terminal state did not supersede queued/running update");
    worker.acknowledge_task_status(task.registration,running);
    worker.acknowledge_task_status("stale-generation",terminal);
    check(worker.task_status_updates(task.registration).size()==1,"old acknowledgement erased a newer terminal notice");
    worker.acknowledge_task_status(task.registration,terminal);worker.acknowledge_task_status(task.registration,terminal);
    check(worker.task_status_updates(task.registration).empty(),"terminal acknowledgement was not idempotent");
    task.spec=workload(0);task.spec.identity.task_id=1;client.submit(worker.incarnation(),task);
    wait([&]{const auto pending=worker.task_status_updates(task.registration);return !pending.empty() && terminal_task_status(pending[0].state);});
    check(worker.task_status_updates(task.registration)[0].state=="succeeded","ordinary task did not publish success status");
    worker.set_cluster_registration("");worker.set_cluster_registration("replacement-generation");
    check(worker.task_status_updates("replacement-generation").empty(),"new registration inherited old status notices");
    ClusterRegistry registry(500,1000);const auto registration=registry.register_worker(worker.worker_id(),worker.incarnation(),worker.endpoint());
    check(registry.task_status_sender(worker.worker_id(),worker.incarnation(),registration).task_status_updates,"status capability was not negotiated");
    rejects([&]{registry.task_status_sender(worker.worker_id(),worker.incarnation(),"stale");});
    std::this_thread::sleep_for(std::chrono::milliseconds(520));
    rejects([&]{registry.task_status_sender(worker.worker_id(),worker.incarnation(),registration);});
    worker.set_task_status_callback({});
    std::atomic<unsigned> terminal_deliveries{0};std::atomic<uint64_t> retried_sequence{0};
    NetworkServer master({"127.0.0.1",0},"127.0.0.1",root/"master");
    ClusterFixture rpc_master(master,[&](const std::string &wire) {
        std::string response;if(handle_membership_request(registry,wire,response))return response;
        throw std::runtime_error("unexpected membership fixture request");
    },[&](const wire::TaskStatusUpdatesRequest &request) {
        registry.task_status_sender(request.worker_id(),request.incarnation(),request.registration());
        std::vector<TaskStatusUpdate> updates;
        for(const auto &value:request.updates())updates.push_back(protobuf::from_wire(value));
        validate_task_status_updates(updates);
        for(const auto &update:updates)if(terminal_task_status(update.state)) {
            if(terminal_deliveries.fetch_add(1)==0) {retried_sequence=update.sequence;throw NetworkError("fixture dropped terminal ACK after receive");}
            check(update.sequence==retried_sequence,"lost ACK retry changed terminal revision");
        }
        return std::string("accepted");
    });master.start();
    {
        WorkerRegistration membership(master.endpoint(),worker,50);
        std::string generation;
        wait([&]{const auto members=registry.members();if(members.empty() || members[0].state!="alive")return false;generation=members[0].worker.registration;return generation!=registration;});
        task.registration=generation;task.spec.identity.task_id=2;client.submit(worker.incarnation(),task);
        wait([&]{return terminal_deliveries>=2;});
        wait([&]{return worker.task_status_updates(generation).empty();});
        check(registry.members()[0].worker.registration==generation && client.status(worker.incarnation(),task.spec.identity).executions==1,
            "lost notification ACK changed registration or replayed execution");
    }
}
void resource_persistence_failure(const fs::path &root) {
    WorkerResourceStatus current;std::mutex view_mutex;
    NetworkServer fixture({"127.0.0.1",0},"127.0.0.1",root);
    WorkerFixture rpc_fixture(fixture,[&](uint8_t command,const std::string &) {
        check(command==worker_rpc::inventory_command,"unexpected persistence fixture request");
        std::lock_guard<std::mutex> lock(view_mutex);
        std::ostringstream wire;
        wire << "LEMO_WORKER_INVENTORY 4 \"resource-persist\" \"v2.0.0\" " << lemo::current_task_protocol << " 10 \"duckdb_hash_2_0_0\" "
            << current.effective.slots << ' ' << current.effective.threads << ' ' << current.effective.memory_bytes
            << " 0 " << current.revision << ' ' << (current.state=="applied" || current.state=="failed") << ' '
            << std::quoted(encode_worker_resources(current.effective)) << " 1 1";
        return RpcResponse{0,wire.str()};
    });fixture.start();
    ClusterRegistry registry(5000,2000);
    const auto generation=registry.register_worker("resource-persist",fixture.incarnation(),fixture.endpoint());
    auto hooks=registry.scheduling();const auto worker=hooks.discover().at(0);
    check(hooks.reserve(worker,{"persist-survivor",0,0,0}),"persistence fixture could not reserve work");
    WorkerResourceStatus candidate;
    {
        std::lock_guard<std::mutex> lock(view_mutex);
        current.state="applying";current.target_revision=2;current.request_id="persist-2";current.target.slots=3;
        candidate=current;candidate.state="applied";candidate.revision=2;candidate.effective=candidate.target;
    }
    const auto staged=root/"resources.tmp",blocked=root/"blocked";
    fs::create_directory(blocked);
    {std::ofstream out(blocked/"keep");out<<"test-owned rename conflict";check(bool(out),"cannot prepare persistence fault");}
    std::promise<void> entered,release;auto writing=entered.get_future();auto resume=release.get_future().share();
    auto applying=std::async(std::launch::async,[&] {
        try {
            worker_detail::publish_resource_status(current,candidate,[&](const WorkerResourceStatus &value) {
                {std::ofstream out(staged);out<<encode_worker_resource_status(value);out.close();check(bool(out),"cannot stage resource snapshot");}
                entered.set_value();
                check(resume.wait_for(std::chrono::seconds(5))==std::future_status::ready,"persistence fixture gate expired");
                fs::rename(staged,blocked); // Real filesystem failure, confined to this fixture.
            });
        }catch(const fs::filesystem_error &){return true;}
        return false;
    });
    struct Release {std::promise<void> &gate;~Release(){try{gate.set_value();}catch(const std::future_error &){}}} unblock{release};
    check(writing.wait_for(std::chrono::seconds(2))==std::future_status::ready,"resource snapshot was not staged");
    registry.heartbeat("resource-persist",fixture.incarnation(),generation);
    const auto during=registry.members().at(0);
    check(during.state=="updating" && during.inventory.resource_revision==1 && during.inventory.slots==2 && during.reserved==1,
        "heartbeat observed an uncommitted resource version");
    release.set_value();check(applying.get(),"resource persistence fixture did not fail");
    check(current.revision==1 && current.effective.slots==2,"failed persistence changed the confirmed resource view");
    // The real Worker rolls its engine back before reporting failed/ready.
    {std::lock_guard<std::mutex> lock(view_mutex);current.state="failed";}
    registry.heartbeat("resource-persist",fixture.incarnation(),generation);
    check(registry.members().at(0).state=="alive" && registry.members().at(0).reserved==1 && hooks.valid(worker),
        "persistence rollback broke membership or lost a live reservation");
    {
        std::lock_guard<std::mutex> lock(view_mutex);
        worker_detail::publish_resource_status(current,candidate,[&](const WorkerResourceStatus &value) {
            {std::ofstream out(staged);out<<encode_worker_resource_status(value);out.close();check(bool(out),"cannot persist successful retry");}
            fs::rename(staged,root/"resources.state");
        });
    }
    registry.heartbeat("resource-persist",fixture.incarnation(),generation);
    const auto after=registry.members().at(0);
    check(after.worker.registration==generation && after.inventory.resource_revision==2 && after.inventory.slots==3 && after.reserved==1,
        "successful persistence did not publish the new version within the same registration");
}
void concurrent_registration(const fs::path &root) {
    for (const bool existing : {false,true}) {
        ClusterRegistry registry(5000,2000);
        std::promise<void> entered,release;auto reading=entered.get_future();auto resume=release.get_future().share();
        std::atomic<bool> pause_old{false};
        std::ostringstream inventory;
        inventory << "LEMO_WORKER_INVENTORY 4 \"registration-race\" \"v2.0.0\" " << lemo::current_task_protocol << " 10 \"duckdb_hash_2_0_0\" 2 4 512000000 0 1 1 "
            << std::quoted(encode_worker_resources(WorkerResourceConfig{})) << " 1 1";
        NetworkServer fixture({"127.0.0.1",0},"127.0.0.1",root/(existing?"existing":"initial"));
        WorkerFixture rpc_fixture(fixture,[&](uint8_t command,const std::string &payload) {
            check(command==worker_rpc::inventory_command,"unexpected registration race request");
            std::istringstream in(payload);std::string incarnation;in>>std::quoted(incarnation);in>>std::ws;
            check(bool(in.eof()) && (incarnation=="seed" || incarnation=="old" || incarnation=="new"),"invalid race fixture incarnation");
            // Model an old inventory read still in flight when a new process
            // registers at the same endpoint. Fault injection is fixture-only.
            if(incarnation=="old" && pause_old.load()) {
                entered.set_value();
                check(resume.wait_for(std::chrono::seconds(5))==std::future_status::ready,"registration fixture gate expired");
            }
            return RpcResponse{0,inventory.str()};
        });fixture.start();
        if(existing)registry.register_worker("registration-race","seed",fixture.endpoint());
        pause_old=true;
        auto stale=std::async(std::launch::async,[&] {
            try {registry.register_worker("registration-race","old",fixture.endpoint());}
            catch(const std::exception &error) {
                return std::string(error.what()).find("membership changed during registration")!=std::string::npos;
            }
            return false;
        });
        struct Release {std::promise<void> &gate;~Release(){try{gate.set_value();}catch(const std::future_error &){}}} unblock{release};
        check(reading.wait_for(std::chrono::seconds(1))==std::future_status::ready,"old inventory did not enter fixture");
        const auto generation=registry.register_worker("registration-race","new",fixture.endpoint());
        auto hooks=registry.scheduling();const auto worker=hooks.discover().at(0);
        const TaskIdentity task{"registration-survivor",0,0,0};
        check(worker.incarnation=="new" && hooks.reserve(worker,task),"new incarnation could not reserve work");
        release.set_value();
        check(stale.get(),"late old inventory was not explicitly fenced");
        const auto member=registry.members().at(0);
        check(member.worker.incarnation=="new" && member.worker.registration==generation && member.reserved==1 && member.occupied==1,
            "late registration replaced the new incarnation or cleared its reservation");
        check(hooks.valid(worker) && registry.task_status_sender("registration-race","new",generation).registration==generation,
            "late registration invalidated the current sender");
        check(registry.register_worker("registration-race","new",fixture.endpoint())==generation &&
            registry.members().at(0).reserved==1,"same-generation retry was not idempotent");
    }
}
void maintenance_capacity() {
    WorkerInventory inventory;
    inventory.duckdb_version = "v2.0.0";
    inventory.hash_semantics = "duckdb_hash_2_0_0";
    inventory.slots = 5;
    inventory.threads = 5;
    inventory.memory_bytes = 1024;
    inventory.snapshot_sequence = 1;
    ClusterRegistry registry(60000, 500, [&](const Endpoint &, const std::string &) { return inventory; });
    inventory.worker_id = "maintenance-a";
    registry.register_worker(inventory.worker_id, "instance-a", {"127.0.0.1",12345});
    inventory.worker_id = "maintenance-b";
    registry.register_worker(inventory.worker_id, "instance-b", {"127.0.0.1",12346});
    auto foreground = registry.scheduling();
    auto maintenance = registry.scheduling(10);
    auto nodes = foreground.discover();
    check(nodes.size() == 2, "maintenance capacity fixture needs both Workers");
    TaskIdentity first{"rewrite-1",0,0,0}, second{"rewrite-2",0,0,0}, sql{"sql",0,0,0};
    check(maintenance.reserve(nodes[0],first) && maintenance.reserve(nodes[0],first),
        "10 slots did not admit one background reservation or preserve its retry");
    check(!maintenance.reserve(nodes[1],second) && foreground.reserve(nodes[1],sql),
        "background budget was not shared or blocked foreground capacity");
    maintenance.release(nodes[0],first);
    check(maintenance.reserve(nodes[1],second), "confirmed release did not restore budget");
    maintenance.release(nodes[1],second);
    registry.drain(nodes[0].worker_id, true);
    check(!maintenance.reserve(nodes[1],second), "five remaining slots rounded up the background budget");
    check(registry.scheduling(20).reserve(nodes[1],second), "configured percentage did not apply");
}

// A stale activity snapshot must never undo a scheduler-confirmed terminal.
void completed_capacity() {
    WorkerInventory inventory;
    inventory.worker_id="terminal-worker";inventory.duckdb_version="v2.0.0";
    inventory.hash_semantics="duckdb_hash_2_0_0";
    inventory.slots=2;inventory.threads=2;inventory.memory_bytes=1024;
    inventory.snapshot_sequence=1;
    ClusterRegistry registry(60000,500,[&](const Endpoint &,const std::string &) {return inventory;});
    const Endpoint endpoint{"127.0.0.1",12345};
    auto registration=registry.register_worker(inventory.worker_id,"old",endpoint);
    auto hooks=registry.scheduling();const auto node=hooks.discover().at(0);
    TaskIdentity a{"terminal",0,0,0},b{"other",0,0,0},c{"next",0,0,0};
    check(hooks.reserve(node,a) && hooks.reserve(node,b),"terminal fixture reserve");
    auto report=inventory;report.snapshot_sequence=2;report.active_attempts={remote_task_key(a)};
    check(registry.heartbeat_report(inventory.worker_id,"old",registration,report),"terminal activity report");
    auto unknown=a;unknown.task_id=99;hooks.completed(node,unknown,3);
    check(registry.members()[0].occupied==2,"unknown completion freed capacity");
    hooks.completed(node,a,3);hooks.completed(node,a,3);
    check(registry.members()[0].occupied==1 && registry.members()[0].reserved==1 && hooks.reserve(node,c),
        "confirmed completion did not immediately free exactly one slot");
    // A newer snapshot may still have been captured before completion.
    ++report.snapshot_sequence;
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    check(registry.members()[0].occupied==2,"in-flight activity resurrected terminal Attempt");
    auto stale=report;
    ++report.snapshot_sequence;report.active_attempts.clear();
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    registry.heartbeat_report(inventory.worker_id,"old",registration,stale);
    check(registry.members()[0].occupied==2,"out-of-order snapshot resurrected forgotten terminal");
    hooks.completed(node,b,3);hooks.completed(node,c,3);
    check(registry.members()[0].occupied==0,"completion without reported activity underflowed capacity");
    // Both reports were captured before the terminal observation: absence
    // before submit must not retire the fence against later captured activity.
    TaskIdentity raced{"raced",0,0,0};
    check(hooks.reserve(node,raced),"raced reserve");
    hooks.completed(node,raced,10);
    report.snapshot_sequence=5;report.active_attempts.clear();
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    report.snapshot_sequence=6;report.active_attempts={remote_task_key(raced)};
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    check(registry.members()[0].occupied==0,"pre-submit empty snapshot discarded terminal fence");
    auto raced_active=report;
    report.snapshot_sequence=11;report.active_attempts.clear();
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    registry.heartbeat_report(inventory.worker_id,"old",registration,raced_active);
    check(registry.members()[0].occupied==0,"pre-terminal snapshot resurrected after fence retirement");
    TaskIdentity legacy{"legacy",0,0,0};
    check(hooks.reserve(node,legacy),"legacy reserve");
    ++report.snapshot_sequence;report.active_attempts={remote_task_key(legacy)};
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    hooks.completed(node,legacy,0);
    check(registry.members()[0].occupied==1,"unsequenced completion discarded uncertain activity");
    ++report.snapshot_sequence;report.active_attempts.clear();
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    check(registry.members()[0].occupied==0,"legacy activity was not reconciled by heartbeat");
    // Explicit abandonment still preserves unknown remote activity.
    auto next=a;next.attempt_id=1;
    check(hooks.reserve(node,next),"next Attempt rejected");
    ++report.snapshot_sequence;report.active_attempts={remote_task_key(next)};
    registry.heartbeat_report(inventory.worker_id,"old",registration,report);
    hooks.release(node,next);
    check(registry.members()[0].occupied==1,"unknown termination released reported activity");
    inventory.snapshot_sequence=1;
    registration=registry.register_worker(inventory.worker_id,"new",endpoint);
    const auto replacement=hooks.discover().at(0);
    check(hooks.reserve(replacement,a),"replacement reserve");
    hooks.completed(node,a,3);
    check(registry.members()[0].occupied==1,"old registration completion freed new capacity");
    hooks.completed(replacement,a,3);
    check(registry.members()[0].occupied==0,"replacement sequence did not reset");
}
void registration_cleanup(const fs::path &root) {
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root);worker.start();
    NetworkClient client(worker.endpoint(),3000);
    worker.set_cluster_registration("");
    auto malformed=protobuf::to_wire(worker.inventory_value());
    malformed.set_snapshot_sequence(0);
    rejects([&]{protobuf::from_wire(malformed);});
    malformed=protobuf::to_wire(worker.inventory_value());
    malformed.set_installed_registration("installed");malformed.set_registration_ready(true);malformed.set_retiring_attempts(1);
    rejects([&]{protobuf::from_wire(malformed);});
    ClusterRegistry registry(60000,1000);
    const auto incarnation=worker.incarnation(), id=worker.worker_id();
    const auto registration=registry.register_worker(id,incarnation,worker.endpoint());
    auto hooks=registry.scheduling();
    check(hooks.discover().empty() && registry.members()[0].state=="reconciling","uninstalled registration offered capacity");
    const auto sequence=worker.begin_cluster_registration();
    worker.set_cluster_registration(registration,sequence);
    registry.heartbeat_report(id,incarnation,registration,worker.inventory_value());
    check(hooks.discover().size()==1,"installed empty registration not ready");
    const auto make_task=[&](uint32_t attempt,int64_t rows) {
        RemoteTask task;task.registration=registration;task.spec.identity={"reentry-query",0,0,attempt};
        task.spec.native_fragment=test::fixed_task_fragment(test::resource_query_fixture(rows),{});
        task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};task.spec.output_directory="/remote/output";
        return task;
    };
    auto complete=make_task(0,0);client.submit(incarnation,complete);
    const auto wait_terminal=[&](const TaskIdentity &identity) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(15);
        while (true) {
            auto status=client.status(incarnation,identity);
            if (terminal_task_status(status.state)) return status;
            check(std::chrono::steady_clock::now()<deadline,"reentry terminal deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    };
    const auto result=wait_terminal(complete.spec.identity);
    check(result.state=="succeeded" && result.result,"reentry fixture failed");
    const auto hashes=client.output_hashes(incarnation,*result.result);
    const auto retained=client.retain_result(incarnation,*result.result,0,hashes.at(0),60000);
    const ResultDescriptor descriptor{retained,logical_scalar_schema(complete.spec.native_fragment->output_schema),{10,1024}};
    const auto batch=client.read_result(incarnation,retained,"result-reader",0,descriptor);
    const auto original_batch=batch->SerializeAsString();
    batch->set_sequence(123);batch->set_end(!batch->end());
    check(original_batch==client.read_result(incarnation,retained,"result-reader",0,descriptor)->SerializeAsString(),
        "Worker result replay advanced the cursor");
    rejects([&]{client.read_result(incarnation,retained,"conflicting-reader",0,descriptor);});
    client.close_result(incarnation,retained,"result-reader");
    rejects([&]{client.read_result(incarnation,retained,"result-reader",0,descriptor);});
    const auto folder=root/ "tmp" / ("session-" +incarnation)/"tasks"/remote_task_key(complete.spec.identity);
    fs::permissions(folder,fs::perms::owner_read|fs::perms::owner_exec);
    auto running=make_task(1,1000000000);client.submit(incarnation,running);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(15);
    while(client.status(incarnation,running.spec.identity).state!="running") {
        check(std::chrono::steady_clock::now()<deadline,"reentry running deadline");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    auto old_report=worker.inventory_value();
    const auto pending=worker.begin_cluster_registration();
    const auto current=worker.begin_cluster_registration();
    rejects([&]{worker.set_cluster_registration("late-registration",pending);});
    worker.set_cluster_registration("replacement-registration",current);
    worker.set_cluster_registration("replacement-registration",current); // lost ACK replay
    rejects([&]{client.submit(incarnation,complete);});
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    const auto blocked=worker.inventory_value();
    check(!blocked.registration_ready && blocked.retiring_attempts,"failed deletion advertised ready");
    auto retry=make_task(2,0);retry.registration="replacement-registration";
    rejects([&]{client.submit(incarnation,retry);});
    // Another reentry cannot forget the preceding cleanup, including terminal files.
    worker.set_cluster_registration("third-registration",worker.begin_cluster_registration());
    check(!worker.inventory_value().registration_ready,"second reentry forgot cleanup");
    fs::permissions(folder,fs::perms::owner_all);
    const auto drained=std::chrono::steady_clock::now()+std::chrono::seconds(15);
    while(!worker.inventory_value().registration_ready) {
        check(std::chrono::steady_clock::now()<drained,"registration cleanup did not converge");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(!fs::exists(folder) && client.capacity(incarnation).running==0 && client.capacity(incarnation).queued==0,
        "registration cleanup leaked task files or execution");
    rejects([&]{client.status(incarnation,running.spec.identity);});
    client.renew_result(incarnation,retained,60000); // independent lease survived
    retry.registration="third-registration";client.submit(incarnation,retry);
    check(wait_terminal(retry.spec.identity).state=="succeeded","old cleanup fenced same-query retry");
    // Restarting the local registration loop can receive the same live token.
    // It must not revive entries already retired while admission was cleared.
    worker.set_cluster_registration("");
    worker.set_cluster_registration("third-registration",worker.begin_cluster_registration());
    const auto restored=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!worker.inventory_value().registration_ready) {
        check(std::chrono::steady_clock::now()<restored,"same-token reinstall revived retired entries");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(client.release_result(incarnation,retained),"retained result did not release");
    const auto close_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!client.close_query(incarnation,"reentry-query")) {
        check(std::chrono::steady_clock::now()<close_deadline,"new query cleanup failed");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    // A valid but wrong installed token never opens Registry admission.
    auto wrong=old_report;wrong.installed_registration="other-registration";wrong.registration_ready=true;
    wrong.retiring_attempts=0;wrong.snapshot_sequence+=100;
    check(registry.heartbeat_report(id,incarnation,registration,wrong),"live preparation report rejected");
    check(hooks.discover().empty(),"wrong installation token opened admission");
    registry.heartbeat_report(id,incarnation,registration,old_report);
    registry.drain(id,true);registry.drain(id,false);
    check(hooks.discover().empty(),"stale ready or resume bypassed preparation");
}
int main(int argc,char **argv) {
    const auto root=fs::temp_directory_path()/("lemo-registry-"+std::to_string(getpid()));
    try {
        if (argc == 2 && std::string(argv[1]) == "--maintenance-capacity") {
            maintenance_capacity();
            std::cout << "PASS cluster background slot budget and resource shrink\n";
            return 0;
        }
        fs::create_directory(root);
        reported_membership(root/"reported");
        cleanup_isolation(root/"cleanup");
        worker_status_outbox(root/"status-outbox");
        if(argc==2 && std::string(argv[1])=="--task-status-only") {std::cout<<"PASS Worker status coalescing, lost ACK and registration fences\n";return 0;}
        stale_resource_inventory(root/"stale-resource-inventory");
        read_drain_observers(root/"read-drain");
        asynchronous_registry_closes(root/"async-close");
        registry_close_stop(root/"close-stop");
        member_channel_ownership();
        registration_cleanup(root/"reentry-cleanup");
        completed_capacity();
        concurrent_registration(root/"registration-race");
        resource_persistence_failure(root/"resource-persistence");
        inventory_capabilities(root/"capability-worker");
        result_capability_snapshot();
        std::string stable,old_incarnation;
        {
            WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker"); worker.start();
            stable=worker.worker_id(); old_incarnation=worker.incarnation();
            worker.set_cluster_registration("");
            ClusterRegistry registry(500); const auto lease=registry.register_worker(stable,old_incarnation,worker.endpoint());
            worker.set_cluster_registration(lease);registry.heartbeat(stable,old_incarnation,lease);
            check(lease==registry.register_worker(stable,old_incarnation,worker.endpoint()),"registration retry changed generation");
            const auto inventory=NetworkClient(worker.endpoint()).inventory(old_incarnation);
            check(inventory.scan_preparation_protocol==1,"Worker lost optional scan preparation capability");
            check(inventory.snapshot_sequence>0 && inventory.slots==2 && inventory.task_protocol==lemo::current_task_protocol && inventory.remote_protocol==15 && inventory.threads>0 && inventory.memory_bytes>0,"invalid resources");
            rejects([&] { registry.register_worker("false-id",old_incarnation,worker.endpoint()); });
            auto hooks=registry.scheduling(); const auto node=hooks.discover().at(0);
            check(node.task_protocol == inventory.task_protocol, "registry discovery lost Task capability");
            check(node.result_lease_protocol==inventory.result_lease_protocol,"registry discovery lost result capability");
            check(node.scan_preparation_protocol==inventory.scan_preparation_protocol,"registry discovery lost optional scan capability");
            uint64_t capability_revision = 0;
            const auto capability_snapshot = hooks.membership_snapshot(capability_revision);
            check(capability_snapshot && capability_snapshot->at(0).worker.task_protocol == inventory.task_protocol,
                "registry membership snapshot lost Task capability");
            NetworkSchedulerBackend managed_backend(500,hooks);
            managed_backend.initialize();
            check(managed_backend.workers().at(0).descriptor().scan_preparation_protocol==inventory.scan_preparation_protocol,
                "managed backend lost optional scan capability");
            check(managed_backend.workers().at(0).descriptor().task_protocol == inventory.task_protocol,
                "managed backend lost membership Task capability");
            rejects([&] { NetworkSchedulerBackend unregistered(500, {}); unregistered.initialize(); });
            TaskIdentity a{"one",0,0,0},b{"two",0,0,0},c{"three",0,0,0};
            // Priority is applied by TaskSchedulerImpl. The resource ledger
            // only commits capacity atomically, without advisory FIFO probes.
            {
                FifoTaskQueue fifo;
                auto wrapped = fifo.scheduling(fifo.admit("offers"), hooks);
                check(hooks.reserve(node,a) && hooks.reserve(node,b), "fixture occupied capacity");
                SchedulingOfferBatch stale({{node,true,0}});
                check(!reserve_worker(stale,0,c,wrapped), "stale offer bypassed authoritative capacity");
                hooks.release(node,a);
                check(bool(reserve_worker(stale,0,c,wrapped)), "released capacity not reusable");
                hooks.release(node,c); hooks.release(node,b);
            }
            {
                auto report = inventory;
                report.active_attempts = {remote_task_key(a), remote_task_key(a)};
                check(registry.heartbeat_report(stable,old_incarnation,lease,report),"active inventory rejected");
                check(hooks.reserve(node,a) && hooks.reserve(node,b),"overlapping reservation rejected");
                check(registry.members()[0].occupied==2 && hooks.offers()[0].occupied==2,"duplicate active key counted twice");
                hooks.release(node,a); hooks.release(node,a);
                check(registry.members()[0].occupied==2 && !hooks.reserve(node,c),"release forgot still-reported active Attempt");
                check(hooks.reserve(node,a) && registry.members()[0].occupied==2,"re-reserving a reported active Attempt consumed a second slot");
                hooks.release(node,a);
                report.active_attempts.clear();
                ++report.snapshot_sequence;
                check(registry.heartbeat_report(stable,old_incarnation,lease,report),"empty inventory rejected");
                check(registry.members()[0].occupied==1,"heartbeat removed unrelated reservation");
                hooks.finish_query(node,b.query_id,true);
                check(registry.members()[0].occupied==0,"query close did not update cached occupancy");
            }
            check(hooks.reserve(node,a) && hooks.reserve(node,a) && hooks.reserve(node,b) && !hooks.reserve(node,c),"cross-query reservations exceed slots");
            auto inflated=node; inflated.slots=100;
            check(!hooks.reserve(inflated,c),"caller capacity bypassed authoritative ledger");
            check(!hooks.can_reserve(inflated,c),"capacity probe bypassed authoritative ledger");
            registry.drain(stable,true);
            check(hooks.discover().empty() && hooks.valid(node) && !hooks.reserve(node,c),"drain terminated active work or admitted work");
            hooks.release(node,a); registry.drain(stable,false);
            check(hooks.reserve(node,c),"reservation not released");
            hooks.finish_query(node,"three",false);
            check(registry.members().at(0).reserved==2,"unconfirmed close freed resources");
            // Worker cleanup may report draining while its maintenance thread
            // owns the cleanup claim. Confirm closure within the lease window;
            // a single heartbeat is not a synchronous deletion guarantee.
            const auto close_deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(500);
            do {
                registry.heartbeat(stable,old_incarnation,lease);
                if(registry.members().at(0).reserved==1)break;
                check(std::chrono::steady_clock::now()<close_deadline,"heartbeat did not reconcile close");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while(true);
            std::this_thread::sleep_for(std::chrono::milliseconds(530));
            check(!hooks.valid(node) && registry.members().at(0).state=="lost","lease did not expire");
            check(registry.members().at(0).reserved==0,"expired generation retained reservations");
            hooks.finish_query(node,"two",false);
            check(registry.describe().find("closing ")==std::string::npos,"expired registration reacquired close obligations");
            bool selected=false;
            check(!hooks.accept(node,[&] { selected=true; }) && !selected,"late result selected");
            const auto next=registry.register_worker(stable,old_incarnation,worker.endpoint());
            check(next!=lease,"same process reused expired generation");
            rejects([&] { registry.heartbeat(stable,old_incarnation,lease); });
            worker.set_cluster_registration(next);
            RemoteTask task; task.spec.identity={"stale",0,0,0};
            const TableDefinition source({"/fixture/input.parquet"},raw_schema());
            const auto workload=test::delayed_query_fixture(test::scan_query_fixture("stale_input",source),200000000);
            task.spec.native_fragment=test::fixed_task_fragment(workload,{{"stale_input",source}});
            task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
            task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
            task.spec.output_directory="/remote/output";
            // Use a real input so rejection is specifically membership admission, before execution.
            const auto data=root/"a.parquet"; DuckDBExecutor db((root/"db").string());
            db.query("COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO "+sql_string(data.string())+" (FORMAT PARQUET)");
            task.spec.inputs={{{},0,"file://"+data.string()}};
            task.files={{}}; task.registration=lease;
            const auto wire=encode_remote_task(task);
            check(wire.rfind("LEMO_REMOTE 5",0)==0 && decode_remote_task(wire).registration==lease,"remote v5 round trip");
            rejects([&] { NetworkClient(worker.endpoint()).submit(old_incarnation,task); });
            task.registration=next; NetworkClient(worker.endpoint()).submit(old_incarnation,task);
            const auto active=NetworkClient(worker.endpoint()).inventory(old_incarnation);
            check(active.active_attempts.size()==1,"active attempt absent from inventory");
            const auto observed=NetworkClient(worker.endpoint()).status(old_incarnation,task.spec.identity);
            const auto later=NetworkClient(worker.endpoint()).inventory(old_incarnation);
            check(active.snapshot_sequence<observed.observation_sequence &&
                observed.observation_sequence<later.snapshot_sequence,"status and inventory do not share observation order");
            registry.heartbeat(stable,old_incarnation,next);
            const auto current=hooks.discover().at(0);
            check(hooks.reserve(current,task.spec.identity),"same active reservation rejected");
            check(registry.members().at(0).occupied==1,"active and reserved attempt counted twice");
            check(hooks.reserve(current,b) && !hooks.reserve(current,c),"foreign active capacity ignored");
            NetworkClient(worker.endpoint()).close_query(old_incarnation,"stale");
            std::string response;
            rejects([&] { handle_membership_request(registry,"LEMO_CLUSTER 2 members",response); });
            rejects([&] { handle_membership_request(registry,cluster_request("members trailing"),response); });
        }
        {
            WorkerServer reboot({"127.0.0.1",0},"127.0.0.1",root/"worker");
            check(reboot.worker_id()==stable && reboot.incarnation()!=old_incarnation,"restart identity changed or incarnation reused");
        }
        {
            WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"online");worker.start();
            NetworkClient client(worker.endpoint(),3000);const auto incarnation=worker.incarnation();
            worker.set_cluster_registration("");
            ClusterRegistry registry(5000);const auto registration=registry.register_worker(worker.worker_id(),incarnation,worker.endpoint());
            worker.set_cluster_registration(registration);registry.heartbeat(worker.worker_id(),incarnation,registration);
            auto config=client.resources(incarnation).effective;config.slots=3;config.threads=3;config.memory_bytes=64000000;
            client.configure_resources(incarnation,1,"resize",config);
            registry.heartbeat(worker.worker_id(),incarnation,registration);
            worker.confirm_resource_revision(worker.resource_revision(),registration,"resize");
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            while(client.resources(incarnation).state!="applied") {
                check(std::chrono::steady_clock::now()<deadline,"online resource deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            registry.heartbeat(worker.worker_id(),incarnation,registration);
            auto members=registry.members();check(members.at(0).worker.registration==registration && members.at(0).worker.slots==3 && members.at(0).inventory.resource_revision==2,"resource update lost registration or capacity");
            auto hooks=registry.scheduling();auto candidate=hooks.discover().at(0);
            check(hooks.reserve(candidate,{"new-a",0,0,0}) && hooks.reserve(candidate,{"new-b",0,0,0}) && hooks.reserve(candidate,{"new-c",0,0,0}) && !hooks.reserve(candidate,{"new-d",0,0,0}),"updated capacity not enforced");
            // The real registration loop observes the local admission fence before changing the thread budget.
            NetworkServer coordinator({"127.0.0.1",0},"127.0.0.1",root/"resource-master");
            ClusterFixture rpc_coordinator(coordinator,[&](const std::string &request) {
                std::string response;check(handle_membership_request(registry,request,response),"unhandled membership request");return response;
            });coordinator.start();
            WorkerRegistration membership(coordinator.endpoint(),worker,50);
            config.threads=4;config.max_temp_bytes=64000000;
            client.configure_resources(incarnation,2,"thread-update",config);
            const auto finish=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            while(client.resources(incarnation).confirmed_revision!=3) {
                check(std::chrono::steady_clock::now()<finish,"master resource confirmation deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            check(worker.incarnation()==incarnation && registry.members().at(0).worker.registration==registration && registry.members().at(0).reserved==3,
                "resource update changed identity or freed unknown reservations");

        }
        fs::remove_all(root); std::cout<<"PASS registry resources, drain, close reconciliation, lease fencing and persistent identity\n"; return 0;
    } catch (const std::exception &e) { std::cerr<<e.what()<<" root="<<root<<'\n'; return 1; }
}
