#include "lemo/common/environment.hpp"
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/native_query_fixture.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/fifo_queue.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/master/dispatch_fence.hpp"
#include "lemo/master/adaptive_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/worker/client.hpp"
#include "../../../../../tests/rpc_fixture.hpp"
#include <algorithm>
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <sys/resource.h>
#include <unistd.h>

using namespace lemo;
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
static std::atomic<bool> stopping{false};
static void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
// This endpoint exercises real framing/codec and scheduling, but never executes
// SQL, publishes data or impersonates a production Worker deployment.
class FixtureWorker {
public:
    FixtureWorker(Endpoint bind, const fs::path &root) : server(bind, bind.host, root) {
        rpc=std::make_unique<WorkerFixture>(server,[this](uint8_t command, const std::string &payload) {
            std::istringstream in(payload); std::string incarnation; in >> std::quoted(incarnation);
            require(incarnation == server.incarnation(), "fixture incarnation mismatch");
            if (command == worker_rpc::inventory_command) {
                WorkerResourceConfig resources; resources.slots = 64; resources.threads = 1; resources.memory_bytes = 268435456;
                std::ostringstream out;
                // This fixture tests scheduling scale, not old Task capability rejection.
                out << "LEMO_WORKER_INVENTORY 4 \"scale-fixture\" \"v2.0.0\" " << WorkerInventory{}.task_protocol << ' ' << WorkerInventory{}.remote_protocol << " \"duckdb_hash_2_0_0\" 64 1 268435456 0 1 1 "
                    << std::quoted(encode_worker_resources(resources)) << " 0 0";
                return RpcResponse{0, out.str()};
            }
            if (command == worker_rpc::submit_command) {
                std::string newline; std::getline(in, newline);
                const auto task = decode_remote_task({std::istreambuf_iterator<char>(in), {}});
                const auto key = remote_task_key(task.spec.identity);
                const auto wire = encode_remote_task(task);
                std::lock_guard<std::mutex> lock(mutex);
                const auto found = tasks.find(key);
                require(found == tasks.end() || found->second.first == wire, "conflicting fixture Attempt");
                if (found == tasks.end()) {
                    ResultManifest result{task.spec.identity,
                        {{0, fs::path("/objects") / (key + "-port-0-part-0"), 1, 100}}};
                    tasks.emplace(key, std::make_pair(wire, encode_result_manifest(result)));
                }
                return RpcResponse{0, "accepted"};
            }
            if (command == worker_rpc::status_command) {
                std::string key; in >> key;
                std::lock_guard<std::mutex> lock(mutex);
                const auto found = tasks.find(key);
                require(found != tasks.end(), "fixture status for unknown Attempt");
                std::ostringstream out; out << "succeeded 1 \"\" " << std::quoted(found->second.second);
                return RpcResponse{0, out.str()};
            }
            if (command == worker_rpc::close_query_command) {
                std::string query; in >> std::quoted(query);
                const auto prefix = remote_task_key({query, 0, 0, 0});
                const auto query_prefix = prefix.substr(0, prefix.find("-stage-"));
                std::lock_guard<std::mutex> lock(mutex);
                for (auto it = tasks.begin(); it != tasks.end();)
                    if (it->first.compare(0, query_prefix.size() + 7, query_prefix + "-stage-") == 0) it = tasks.erase(it);
                    else ++it;
                return RpcResponse{0, "closed"};
            }
            if (command == worker_rpc::cancel_command) return RpcResponse{0, "terminal"};
            throw std::runtime_error("unsupported scale fixture command");
        });
        server.start();
    }
    ~FixtureWorker() { server.stop(); server.join(); }
    NetworkServer server;
private:
    std::unique_ptr<WorkerFixture> rpc;
    std::mutex mutex;
    std::map<std::string, std::pair<std::string, std::string>> tasks;
};
struct Query {
    std::mutex terminal;
    DispatchFence fence{terminal};
    Clock::time_point admitted;
    std::vector<double> selected_ms;
    std::shared_ptr<TaskSchedulerQuery> context;
    uint64_t ticket = 0;
    std::string name;
    ~Query() { if (context) context->detach(); }
};
static RemoteTask request(const std::string &query, uint32_t task) {
    // Compile once outside the measured task loop; this is a protocol/scheduler
    // fixture, not a second planner or a query-planning benchmark.
    static const TaskSpec prototype = [] {
        const TableDefinition source({"/fixture/input.parquet"},raw_schema());
        const auto bound=test::scan_query_fixture("scale_input",source);
        const auto plan=compile_native_query(bound,{{"scale_input",source}},1);
        require(plan.stages.size()==1 && plan.stages.front().tasks.size()==1 &&
                plan.stages.front().native_fragment.has_value(),"scale fixture must compile to one native task");
        auto spec=plan_task_spec(plan,plan.stages.front(),plan.stages.front().tasks.front(),
            {"scale",1,0,0},"/output");
        spec.inputs={{{},0,{},true}};
        return spec;
    }();
    RemoteTask value;value.spec=prototype;value.spec.identity={query,1,task,0};value.files={{}};
    return value;
}
static void run_case(Endpoint endpoint, unsigned total, unsigned concurrency, unsigned round, std::ostream &out) {
    (void)request("warmup",0);
    NetworkClient client(endpoint, 3000); const auto incarnation = client.health();
    require(task_protocol_compatible(request("warmup",0).spec,client.inventory(incarnation).task_protocol),
        "scale Worker cannot execute the measured Task protocol");
    ClusterRegistry registry(600000, 3000); registry.register_worker("scale-fixture", incarnation, endpoint);
    FifoTaskQueue fifo; TaskSchedulerImpl scheduler;
    const bool diagnostic = lemo::get_environment("LEMO_SCHEDULER_SCALE_DIAGNOSTIC") != nullptr;
    uint64_t placements = 0, placement_ns = 0;
    std::vector<std::unique_ptr<Query>> queries;
    const auto begin = Clock::now();
    rusage cpu_begin{}; getrusage(RUSAGE_SELF, &cpu_begin);
    for (unsigned i = 0; i < concurrency; ++i) {
        auto state = std::make_unique<Query>(); auto *q = state.get();
        const auto name = "scale-" + std::to_string(total) + "-" + std::to_string(concurrency) + "-" + std::to_string(round) + "-" + std::to_string(i);
        q->name = name; q->ticket = fifo.admit(name); q->admitted = Clock::now();
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [] {};
        callbacks.submit_fenced = [q](const auto &send) { q->fence.run(send); };
        callbacks.acquire_dispatch = [q] { return q->fence.try_acquire(); };
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.event = [](const auto &) {};
        callbacks.read_result = [](const auto &task, const auto &, const auto &result) {
            require(remote_task_key(task.spec.identity) == remote_task_key(result.identity), "scale result identity mismatch");
            return std::vector<std::string>{std::string(64, 'a')};
        };
        callbacks.confirm_result = [q](const auto &, const auto &, const auto &, const auto &) {
            return PreparedTaskResult{ [q] {
                q->selected_ms.push_back(std::chrono::duration<double, std::milli>(Clock::now() - q->admitted).count());
            }};
        };
        NetworkOptions options; options.rpc_timeout_ms = 3000; options.admission_timeout_ms = 180000;
        auto resources = registry.scheduling();
        auto hooks = fifo.scheduling(q->ticket, resources);
        if (diagnostic) {
            auto place = hooks.place_offers;
            hooks.place_offers = [&, place](auto &offers, size_t start, const auto &task) {
                const auto started = Clock::now(); ++placements;
                auto result = place(offers, start, task);
                placement_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - started).count();
                return result;
            };
        }
        q->context = scheduler.create_query(name, options,hooks,lemo::test::with_dispatch(callbacks));
        q->context->initialize();
        std::vector<RemoteTask> tasks;
        for (unsigned task = i; task < total; task += concurrency) tasks.push_back(request(name, task));
        q->context->submit_tasks({1, 1}, std::move(tasks)); queries.push_back(std::move(state));
    }
    unsigned completed = 0;
    std::vector<bool> done(concurrency, false);
    while (completed < concurrency) {
        require(Clock::now() - begin < std::chrono::seconds(180), "scale case deadline");
        for (unsigned i = 0; i < queries.size(); ++i) if (!done[i]) {
            for (const auto &event : queries[i]->context->poll()) {
                require(event.kind == TaskSetEventKind::Completed, "scale TaskSet failed");
                done[i] = true; ++completed;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const auto seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    rusage cpu_end{}; getrusage(RUSAGE_SELF, &cpu_end);
    std::vector<double> latencies;
    uint64_t maximum_turn_steps = 0, steps = 0;
    for (auto &q : queries) {
        q->context->detach();
        const auto stats = q->context->work_stats(); maximum_turn_steps = std::max(maximum_turn_steps, stats.maximum_turn_steps); steps += stats.task_steps;
        latencies.insert(latencies.end(), q->selected_ms.begin(), q->selected_ms.end());
        const auto workers = q->context->workers();
        for (size_t n = 0; n < workers.size(); ++n) {
            const bool closed = q->context->close_query(n); require(closed, "scale query not closed");
            registry.scheduling().finish_query(workers[n].descriptor(), q->name, closed);
        }
        fifo.close(q->ticket);
    }
    require(latencies.size() == total, "scale selected count mismatch");
    for (const auto &member : registry.members()) require(member.reserved == 0 && member.occupied == 0, "scale reservations leaked");
    std::sort(latencies.begin(), latencies.end());
    const auto cpu = [](const rusage &r) { return r.ru_utime.tv_sec + r.ru_utime.tv_usec / 1e6 + r.ru_stime.tv_sec + r.ru_stime.tv_usec / 1e6; };
    const auto peak_rss_kib = cpu_end.ru_maxrss
#ifdef __APPLE__
        / 1024
#endif
        ;
    out << "{\"tasks\":" << total << ",\"queries\":" << concurrency << ",\"round\":" << round
        << ",\"seconds\":" << seconds << ",\"tasks_per_second\":" << total / seconds
        << ",\"selection_latency_p50_ms\":" << latencies[latencies.size() / 2]
        << ",\"selection_latency_p95_ms\":" << latencies[(latencies.size() - 1) * 95 / 100]
        << ",\"cpu_seconds\":" << cpu(cpu_end) - cpu(cpu_begin)
        << ",\"diagnostic\":" << (diagnostic ? "true" : "false")
        << ",\"placement_calls\":" << placements << ",\"placement_ns\":" << placement_ns
        << ",\"peak_rss_kib\":" << peak_rss_kib << ",\"maximum_turn_steps\":" << maximum_turn_steps << ",\"task_steps\":" << steps << "}\n";
    out.flush();
}
int main(int argc, char **argv) {
    try {
        if (argc == 4 && std::string(argv[1]) == "--fixture-worker") {
            FixtureWorker worker(Endpoint::parse(argv[2]), argv[3]);
            std::signal(SIGTERM, [](int) { stopping = true; });
            std::signal(SIGINT, [](int) { stopping = true; });
            std::cout << worker.server.endpoint().str() << std::endl;
            while (!stopping) std::this_thread::sleep_for(std::chrono::milliseconds(50));
            return 0;
        }
        const auto root = fs::temp_directory_path() / ("lemo-scale-" + std::to_string(getpid()));
        require(fs::create_directory(root), "fresh scale directory required");
        std::unique_ptr<FixtureWorker> local;
        Endpoint endpoint;
        const char *remote = lemo::get_environment("LEMO_SCHEDULER_SCALE_ENDPOINT");
        if (remote) endpoint = Endpoint::parse(remote);
        else { local = std::make_unique<FixtureWorker>(Endpoint{"127.0.0.1", 0}, root / "worker"); endpoint = local->server.endpoint(); }
        std::ofstream file;
        if (const char *path = lemo::get_environment("LEMO_SCHEDULER_SCALE_REPORT")) { require(!fs::exists(path), "scale report already exists"); file.open(path); require(bool(file), "cannot open scale report"); }
        auto &out = file.is_open() ? static_cast<std::ostream &>(file) : std::cout;
        if (lemo::get_environment("LEMO_SCHEDULER_SCALE_DIAGNOSTIC")) {
            require(remote != nullptr, "diagnostic requires an exclusive remote fixture endpoint");
            run_case(endpoint, 10000, 8, 0, out);
        } else {
            for (unsigned round = 0; round < (remote ? 3U : 1U); ++round)
                for (auto count : (remote ? std::vector<unsigned>{1024, 10000} : std::vector<unsigned>{64, 512}))
                    for (auto concurrency : {1U, 8U}) run_case(endpoint, count, concurrency, round, out);
        }
        local.reset(); fs::remove_all(root);
        std::cout << "PASS bounded TaskScheduler/FIFO/Registry with synthetic results; no SQL/data-plane capacity claim\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
