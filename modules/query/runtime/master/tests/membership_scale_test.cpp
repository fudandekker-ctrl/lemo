#include "lemo/cluster/registry.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include "lemo/protocol/remote_task.hpp"
#include "lemo/transport/server.hpp"
#include "../../../../../tests/worker_commands_fixture.hpp"
#include <atomic>
#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <future>
#include <condition_variable>
#include <unistd.h>

using namespace lemo;
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
WorkerInventory inventory(const std::string &id) {
    WorkerInventory value;
    value.worker_id = id;
    value.duckdb_version = "v2.0.0";
    value.task_protocol = lemo::current_task_protocol;
    value.remote_protocol = 10;
    value.hash_semantics = "duckdb_hash_2_0_0";
    value.slots = 2;
    value.threads = 4;
    value.memory_bytes = 64000000;
    return value;
}
void registration_storms() {
    std::mutex mutex;std::condition_variable wake;bool released=false;
    std::atomic<unsigned> entered{0};
    auto reader=[&](const Endpoint &,const std::string &incarnation) {
        if (incarnation!="healthy" && incarnation!="new") {
            ++entered;std::unique_lock<std::mutex> lock(mutex);
            check(wake.wait_for(lock,std::chrono::seconds(3),[&]{return released;}),"registration gate deadline");
        }
        return inventory(incarnation=="old" || incarnation=="new" ? "replace" : incarnation);
    };
    ClusterRegistry registry(500,1000,reader);
    const Endpoint endpoint{"127.0.0.1",12345};
    const auto healthy=registry.register_worker("healthy","healthy",endpoint);
    auto first=std::async(std::launch::async,[&]{return registry.register_worker("join-a","join-a",{"127.0.0.1",12346});});
    auto second=std::async(std::launch::async,[&]{return registry.register_worker("join-b","join-b",{"127.0.0.1",12347});});
    try {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        while (entered<2) {check(std::chrono::steady_clock::now()<deadline,"verification gates did not start");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
        bool busy=false;
        try {registry.register_worker("overflow","overflow",{"127.0.0.1",12348});}catch(const WorkerBusy &){busy=true;}
        check(busy && entered==2,"join storm exceeded verification budget");
        for (unsigned i=0;i<8;++i) {
            check(registry.heartbeat_report("healthy","healthy",healthy,inventory("healthy")),"join storm blocked established heartbeat");
            std::this_thread::sleep_for(std::chrono::milliseconds(80));
        }
    } catch (...) {{std::lock_guard<std::mutex> lock(mutex);released=true;}wake.notify_all();throw;}
    {std::lock_guard<std::mutex> lock(mutex);released=true;}wake.notify_all();first.get();second.get();
    // A delayed old-process verification must not overwrite a newer registration.
    {std::lock_guard<std::mutex> lock(mutex);released=false;}entered=0;
    auto old=std::async(std::launch::async,[&] {
        try {registry.register_worker("replace","old",{"127.0.0.1",12349});return false;}
        catch(const WorkerBusy &){return true;}
    });
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
    while (!entered) {check(std::chrono::steady_clock::now()<deadline,"old verification did not start");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    const auto replacement=registry.register_worker("replace","new",{"127.0.0.1",12349});
    {std::lock_guard<std::mutex> lock(mutex);released=true;}wake.notify_all();
    check(old.get(),"late old verification replaced the new process");
    check(registry.heartbeat_report("replace","new",replacement,inventory("replace")),"new process was fenced by old verification");
}
void endpoint_replacement(bool check_retention) {
    ClusterRegistry registry(500,1000,[](const Endpoint &,const std::string &id){return inventory(id);});
    const Endpoint endpoint{"127.0.0.1",12345};
    const auto old=registry.register_worker("old","old",endpoint);
    auto hooks=registry.scheduling();const auto node=hooks.discover()[0];
    std::this_thread::sleep_for(std::chrono::milliseconds(550));
    const auto replacement=registry.register_worker("new","new",endpoint);
    check(!hooks.valid(node) && !registry.heartbeat_report("old","old",old,inventory("old")),"endpoint reuse revived old identity");
    check(registry.heartbeat_report("new","new",replacement,inventory("new")),"lost endpoint could not be reused");
    if (!check_retention) return;
    // Exercise production retention (60 seconds), without shortening the clock.
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(63);
    while (!registry.members().empty()) {
        check(std::chrono::steady_clock::now()<deadline,"lost history was not reclaimed");
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    check(!hooks.valid(node) && !registry.heartbeat_report("old","old",old,inventory("old")),"reclaimed generation accepted stale report");
    const auto again=registry.register_worker("old","old",endpoint);
    check(again!=old,"history reclamation reused an old token");
    std::cout<<"PASS production retention, endpoint reuse, stale reports and old output fencing\n";
}

}
int main(int argc,char **argv) {
    const auto root=fs::temp_directory_path()/("lemo-membership-scale-"+std::to_string(getpid()));
    try {
        if (argc == 2 && std::string(argv[1]) == "--gc") { endpoint_replacement(true); return 0; }
        if (argc == 2 && std::string(argv[1]) == "--identity") { endpoint_replacement(false); return 0; }
        registration_storms();
        // Model distinct Worker replies without relying on OS-specific loopback
        // aliases. Real reverse RPC and TCP acceptance are covered separately.
        std::atomic<size_t> probes{0};
        ClusterRegistry registry(60000,1000,[&](const Endpoint &,const std::string &id) {
            ++probes;return inventory(id);
        });
        constexpr unsigned count=12000;
        std::vector<SchedulingWorker> workers;workers.reserve(count);
        const auto begin=std::chrono::steady_clock::now();
        for (unsigned i=0;i<count;++i) {
            const auto id="node-"+std::to_string(i);
            const Endpoint endpoint{"127."+std::to_string(1+i/65536)+"."+std::to_string((i/256)%256)+"."+std::to_string(i%256),uint16_t(12345)};
            const auto registration=registry.register_worker(id,id,endpoint);
            workers.push_back({endpoint,id,registration,2});
        }
        check(probes==count,"registration skipped instance verification");
        const auto hooks=registry.scheduling();
        check(hooks.discover().size()==count,"members above 1024 were rejected");
        for (unsigned i=0;i<count;++i) {
            const auto id="node-"+std::to_string(i);
            check(registry.heartbeat_report(id,id,workers[i].registration,inventory(id)),"report rejected");
            check(hooks.valid(workers[i]),"valid identity lost");
            check(hooks.reserve(workers[i],{"scale",0,i,0}),"reservation failed");
        }
        // Registered reports and per-member validation must not reverse-poll.
        check(probes==count,"reported heartbeats generated reverse RPCs");
        auto backend_hooks=hooks;unsigned snapshots=0,validations=0;
        backend_hooks.valid=[&](const auto &worker){++validations;return hooks.valid(worker);};
        backend_hooks.membership_snapshot=[&](uint64_t &version) {
            auto view=hooks.membership_snapshot(version);if(view)++snapshots;return view;
        };
        NetworkSchedulerBackend backend(1000,backend_hooks);backend.initialize();
        for (unsigned i=0;i<100;++i) backend.refresh();
        check(snapshots==1 && validations==0,"unchanged membership was rescanned per scheduler turn");
        check(backend.workers().size()==count,"scheduler lost scale members");
        registry.drain("node-0",true);backend.refresh();
        check(!backend.workers()[0].outputs_lost,"drain revoked a live registration");
        auto stale=workers.back();stale.registration="stale-generation";
        check(!hooks.valid(stale) && !hooks.reserve(stale,{"stale",0,0,0}),"stale generation admitted");
        check(!registry.heartbeat_report("node-11999","node-11999",stale.registration,
            inventory("node-11999")),"stale report renewed a lease");
        for (unsigned i=0;i<count;++i) hooks.release(workers[i],{"scale",0,i,0});
        const auto elapsed=std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()-begin).count();
        std::cout<<"PASS "<<count<<" logical members; "<<probes<<" fixture inventory verifications; report/reserve/refresh/fences; elapsed_ms="<<elapsed<<"\n";
        // This is control-plane emulation, not 12000 Worker processes or SQL proof.
        fs::remove_all(root);return 0;
    } catch (const std::exception &error) {std::cerr<<error.what()<<" root="<<root<<'\n';return 1;}
}
