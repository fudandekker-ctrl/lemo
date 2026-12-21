#include "control_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/rpc_fixture.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/client.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <sstream>
#include <set>
#include <thread>
using namespace lemo;
namespace fs = std::filesystem;
// Control-plane measurement only: Workers acknowledge synthetic selected metadata.
// No payload, ResultStore validation or SQL computation is performed here.
namespace {
using Clock = std::chrono::steady_clock;
using WallClock = std::chrono::system_clock;
class LeaseWorker final : public WorkerFixture {
    static int64_t deadline_ms(grpc::CallbackServerContext *context) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(context->deadline().time_since_epoch()).count();
    }
public:
    using WorkerFixture::WorkerFixture;
    std::atomic<int64_t> hold_deadline{0}, renewal_deadline{0};

    grpc::ServerUnaryReactor *RetainResult(grpc::CallbackServerContext *context,
        const wire::RetainResultRequest *request, wire::Ack *response) override {
        hold_deadline = deadline_ms(context);
        return WorkerFixture::RetainResult(context, request, response);
    }
    grpc::ServerUnaryReactor *RenewResult(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        renewal_deadline = deadline_ms(context);
        return WorkerFixture::RenewResult(context, request, response);
    }
};

struct LeaseSample {
    std::mutex mutex;
    std::condition_variable entered;
    std::set<std::string> active_owners;
    unsigned hold_peak = 0, renew_peak = 0;
    std::map<std::string,ResultManifest> tasks;
    std::map<std::string,std::string> origins;
    std::vector<std::string> phases;
    std::map<std::string,std::string> held, renewed;
    Clock::time_point first_hold{}, last_hold{}, first_renew{}, last_renew{};
    unsigned active=0, peak=0, completed_holds=0;
    int64_t hold_us=0, renew_us=0;
};
int64_t micros(Clock::time_point a, Clock::time_point b) {
    return std::chrono::duration_cast<std::chrono::microseconds>(b-a).count();
}
void sample(const fs::path &root, unsigned files, unsigned owners, unsigned delay_ms, unsigned round,
            unsigned window = 0, std::optional<int> task_timeout_ms = std::nullopt) {
    fs::create_directories(root);
    LeaseSample observation;
    std::vector<std::unique_ptr<NetworkServer>> servers;
    std::vector<std::unique_ptr<LeaseWorker>> fixtures;
    std::vector<SchedulingWorker> workers;
    for(unsigned owner=0;owner<owners;++owner) {
        servers.push_back(std::make_unique<NetworkServer>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/std::to_string(owner)));
        auto *server=servers.back().get();
        fixtures.push_back(std::make_unique<LeaseWorker>(*server,[&,server](uint8_t command,const std::string &payload)->RpcResponse {
            std::istringstream input(payload);std::string incarnation;input>>std::quoted(incarnation);
            check(incarnation==server->incarnation(),"lease sample changed Worker incarnation");
            if(command==worker_rpc::inventory_command) {
                WorkerResourceConfig resources;resources.slots=16;resources.threads=16;resources.memory_bytes=64000000;
                std::ostringstream out;
                out<<"LEMO_WORKER_INVENTORY 3 \"lease-sample\" "<<std::quoted(DuckDBExecutor::version())<<' '
                    <<WorkerInventory{}.task_protocol<<' '<<WorkerInventory{}.remote_protocol
                    <<" \"duckdb_hash_2_0_0\" 16 16 64000000 0 1 1 "<<std::quoted(encode_worker_resources(resources))<<" 2";
                return {0,out.str()};
            }
            if(command==worker_rpc::submit_command) {
                input>>std::ws;const auto task=decode_remote_task(std::string(std::istreambuf_iterator<char>(input),{}));
                ResultManifest manifest{task.spec.identity,{{0,fs::path("/objects")/(remote_task_key(task.spec.identity)+"-port-0-part-0"),16/files,1024/files}}};
                std::lock_guard<std::mutex> lock(observation.mutex);observation.tasks.emplace(remote_task_key(task.spec.identity),manifest);
                observation.origins.emplace(remote_task_key(task.spec.identity),server->incarnation());
                return {0,"accepted"};
            }
            if(command==worker_rpc::status_command) {
                std::string key;input>>std::quoted(key);
                std::lock_guard<std::mutex> lock(observation.mutex);
                std::ostringstream out;out<<"succeeded 1 \"\" "<<std::quoted(encode_result_manifest(observation.tasks.at(key)));return {0,out.str()};
            }
            if(command==worker_rpc::output_metadata_command)return {0,"LEMO_OUTPUT_HASHES 1 1 \""+std::string(64,'a')+"\""};
            if(command==worker_rpc::close_query_command)return {0,"closed"};
            if(command==worker_rpc::cancel_command)return {0,"accepted"};
            if(command==worker_rpc::result_lease_command) {
                std::string verb;input>>verb;
                if(verb=="release_query")return {0,"released"};
                unsigned ttl;input>>ttl;check(ttl==3600000,"prepublication lease changed");
                std::string key;
                if(verb=="hold") {
                    unsigned index;std::string digest,wire;input>>index>>std::quoted(digest)>>std::quoted(wire);
                    const auto manifest=decode_result_manifest(wire);
                    check(index==0 && digest==std::string(64,'a'),"lease sample changed selected output");
                    const auto task_key=remote_task_key(manifest.identity);
                    {std::lock_guard<std::mutex> lock(observation.mutex);
                        check(encode_result_manifest(observation.tasks.at(task_key))==wire &&
                            observation.origins.at(task_key)==server->incarnation(),"retain changed selected producer");}
                    key=task_key+"-result-0-held";
                } else {check(verb=="renew","unexpected lease phase");input>>std::quoted(key);}
                const auto begin=Clock::now();
                {
                    std::unique_lock<std::mutex> lock(observation.mutex);
                    if (window) {
                        check(observation.active_owners.insert(incarnation).second, "same owner received concurrent leases");
                        auto &peak = verb == "hold" ? observation.hold_peak : observation.renew_peak;
                        peak = std::max(peak, observation.active + 1);
                        observation.entered.notify_all();
                    }
                    observation.phases.push_back(verb);observation.peak=std::max(observation.peak,++observation.active);
                    if(verb=="hold") {
                        if(observation.first_hold==Clock::time_point{} || begin<observation.first_hold)observation.first_hold=begin;
                        check(observation.held.emplace(key,server->incarnation()).second,"duplicate retained key");
                    } else {
                        check(observation.completed_holds==files,"renewal preceded completed retention");
                        check(observation.held.at(key)==server->incarnation(),"renewal changed owner");
                        check(observation.renewed.emplace(key,server->incarnation()).second,"duplicate renewal key");
                        if(observation.first_renew==Clock::time_point{} || begin<observation.first_renew)observation.first_renew=begin;
                    }
                    if (window) {
                        check(observation.active <= window, "result retention exceeded the configured window");
                        check(observation.entered.wait_for(lock, std::chrono::seconds(2), [&] {
                            return (verb == "hold" ? observation.hold_peak : observation.renew_peak) == window;
                        }), "first requests did not fill the configured window");
                    }
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                const auto end=Clock::now();
                {
                    std::lock_guard<std::mutex> lock(observation.mutex);--observation.active;
                    if (window) observation.active_owners.erase(incarnation);
                    if(verb=="hold"){++observation.completed_holds;observation.last_hold=std::max(observation.last_hold,end);observation.hold_us+=micros(begin,end);}
                    else {observation.last_renew=std::max(observation.last_renew,end);observation.renew_us+=micros(begin,end);}
                }
                return {0,verb=="hold"?key:"renewed"};
            }
            return {1,"unexpected lease sample RPC"};
        }));
        server->start();workers.push_back({server->endpoint(),server->incarnation(),"registration-"+std::to_string(owner),16});
        workers.back().task_protocol=WorkerInventory{}.task_protocol;
        workers.back().result_lease_protocol=2;
    }
    SchedulingHooks hooks;hooks.discover=[&]{return workers;};hooks.valid=[](const auto &){return true;};
    hooks.reserve=[](const auto &,const auto &){return true;};hooks.release=[](const auto &,const auto &){};
    hooks.accept=[](const auto &,const auto &apply){apply();return true;};hooks.finish_query=[](const auto &,const auto &,bool){};
    std::vector<fs::path> inputs;
    for(unsigned i=0;i<files;++i)inputs.push_back(root/("source-"+std::to_string(i)));
    auto plan=test::native_partitioned_scan(inputs,1);
    plan.stages.front().exchanges.clear();
    for(auto &task:plan.stages.front().tasks)task.output_ports={{0,OutputLayout::Single,1,0,0}};
    plan.result_stage=0;validate_plan(plan);
    auto scheduler=std::make_shared<TaskSchedulerImpl>();
    NetworkOptions settings;
    if (task_timeout_ms) settings.task_timeout_ms = *task_timeout_ms;
    if (window) settings.result_retention_concurrency = window;
    NetworkCoordinator coordinator(root/"query",settings,hooks,scheduler);
    const auto before = WallClock::now();
    const auto start=Clock::now();const auto result=coordinator.execute_result(plan,QueryResultDelivery::RemotePartitions);const auto published=Clock::now();
    const auto after = WallClock::now();
    if (task_timeout_ms) {
        // Bound the actual RPC start by the enclosing operation, allowing for gRPC wire rounding.
        const auto within = [&](int64_t deadline, int expected_ms) {
            const auto sent = WallClock::time_point(std::chrono::milliseconds(deadline - expected_ms));
            // grpc_core::Timeout::FromMillis rounds these deadlines up to 10 ms or 100 ms.
            const int quantum = expected_ms < 10000 ? 10 : 100;
            return sent >= before - std::chrono::milliseconds(10) && sent <= after + std::chrono::milliseconds(quantum + 10);
        };
        const auto &worker = *fixtures.front();
        const auto start_ms = std::chrono::duration_cast<std::chrono::milliseconds>(before.time_since_epoch()).count();
        std::cout << "LEASE_DEADLINE task_ms=" << settings.task_timeout_ms << " hold_from_start_ms="
                  << worker.hold_deadline - start_ms << " renew_from_start_ms=" << worker.renewal_deadline - start_ms
                  << " operation_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(after - before).count() << '\n';
        check(within(worker.hold_deadline, 60000), "unexpected initial result retention deadline");
        check(within(worker.renewal_deadline, 3000), "Task execution deadline leaked into renewal");
    }
    check(result.remote_files.size()==files && observation.phases.size()==2*files,"selected lease RPC count changed");
    for(unsigned i=0;i<2*files;++i)check(observation.phases[i]==(i<files?"hold":"renew"),"renewal preceded complete retention");
    uint64_t bytes=0;std::set<std::string> actual_owners;
    for(const auto &file:result.remote_files){bytes+=file.bytes;actual_owners.insert(file.owner.str());}
    check(actual_owners.size()==owners,"lease sample did not exercise configured owners");
    check(bytes==1024 && observation.held.size()==files && observation.renewed.size()==files,"selected result metadata changed");
    for(const auto &file:result.remote_files)check(observation.held.at(file.key)==file.incarnation &&
        observation.renewed.at(file.key)==file.incarnation,"selected key did not complete retention and renewal");
    if (window) {
        check(observation.hold_peak == window && observation.renew_peak == window &&
            observation.active_owners.empty() && !observation.active, "retention did not drain the configured window");
        return;
    }
    std::cout<<"LEASE_COST warmup="<<(round==0)<<" files="<<files<<" owners="<<owners<<" delay_ms="<<delay_ms<<" sample="<<round
        <<" hold_us="<<micros(observation.first_hold,observation.last_hold)<<" renew_us="<<micros(observation.first_renew,observation.last_renew)
        <<" span_us="<<micros(observation.first_hold,observation.last_renew)<<" handler_us="<<observation.hold_us+observation.renew_us
        <<" execute_us="<<micros(start,published)<<" peak="<<observation.peak<<'\n';
}
}
void remote_result_cost(const fs::path &root) {
    sample(root / "deadline-disabled", 1, 1, 0, 0, 1, 0);
    sample(root / "deadline-default", 1, 1, 0, 0, 1, 60000);
    sample(root / "deadline-extended", 1, 1, 0, 0, 1, 120000);
    for (unsigned window : {1u, 2u, 3u, 4u})
        sample(root / ("window-" + std::to_string(window)), 16, 4, 5, 0, window);
    for(unsigned round=0;round<6;++round) {
        for(unsigned files:{1u,4u,16u})for(unsigned delay:{0u,5u})
            sample(root/(std::to_string(round)+"-"+std::to_string(files)+"-"+std::to_string(delay)),files,1,delay,round);
        sample(root/(std::to_string(round)+"-owners"),16,4,5,round);
    }
}
