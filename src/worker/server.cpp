#include "cspark/protocol/rpc_commands.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/worker.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "../transport/detail.hpp"

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
using namespace worker_rpc;
namespace {
uint64_t elapsed_ns(std::chrono::steady_clock::time_point start) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start).count());
}
uint64_t wall_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
struct PhaseTimer {
    uint64_t &counter;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    ~PhaseTimer() { counter += elapsed_ns(start); }
};
struct AttemptMeasurement {
    WorkerTimings &destination;
    std::mutex &mutex;
    WorkerTimings &attempt;
    bool &ready;
    uint64_t &finished_ms;
    WorkerTimings value;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    ~AttemptMeasurement() {
        value.total_ns = elapsed_ns(start);
        std::lock_guard<std::mutex> lock(mutex);
        attempt=value;ready=true;finished_ms=wall_ms();
        ++destination.completed_attempts;
        destination.total_ns += value.total_ns;
        destination.input_fetch_ns += value.input_fetch_ns;
        destination.task_execute_ns += value.task_execute_ns;
        destination.publication_ns += value.publication_ns;
        destination.source_fetch_ns += value.source_fetch_ns;
        destination.exchange_fetch_ns += value.exchange_fetch_ns;
        destination.unknown_fetch_ns += value.unknown_fetch_ns;
        destination.source_bytes += value.source_bytes;
        destination.exchange_bytes += value.exchange_bytes;
        destination.unknown_bytes += value.unknown_bytes;
    }
};

Socket lock_worker_root(const fs::path &root) {
    fs::create_directories(root);
    Socket lock(::open((root / "worker.lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600));
    require(lock.fd >= 0 && ::flock(lock.fd, LOCK_EX | LOCK_NB) == 0, "Worker root is already in use or cannot be locked");
    return lock;
}

using FetchFailure = ShuffleFetchFailure;

}
struct WorkerServer::Impl {
    struct Entry {
        RemoteTask request;
        std::string canonical;
        bool cancelled = false;
        std::atomic<bool> publication_stop{false};
        bool active = false;
        std::shared_ptr<DuckDBExecutor> executor;
        std::string state = "queued";
        uint64_t executions = 0;
        std::string detail;
        std::optional<ResultManifest> result;
        std::optional<uint32_t> failed_input;
        WorkerTimings measurement;
        bool measurement_ready=false;
        uint64_t started_ms=0, finished_ms=0;
    };
    fs::path root;
    Socket root_lock;
    NetworkServer transport;
    fs::path session_root;
    std::string session;
    std::string stable_worker_id, cluster_registration;
    bool cluster_managed = false;
    static constexpr uint32_t execution_slots = WorkerNode::execution_slots;
    std::unique_ptr<WorkerNode> node;
    TablePublisher publisher;
    NativeTableWriter native_writer;
    TableReleaseCheck release_check, reconcile;
    std::mutex release_mutex;
    std::atomic<bool> stopping{false};
    std::mutex mutex;
    std::condition_variable task_ready;
    std::deque<std::shared_ptr<Entry>> queue;
    std::map<std::string, std::shared_ptr<Entry>> entries;
    std::set<std::string> closed_queries;
    uint64_t total_executions = 0;
    WorkerTimings timing_totals;
    std::vector<std::thread> execution_threads;

    Impl(Endpoint bind, const std::string &advertise, fs::path directory,
         TablePublisher publish, TableReleaseCheck release, TableReleaseCheck recover, NativeTableWriter native)
        : root(fs::absolute(directory).lexically_normal()), root_lock(lock_worker_root(root)),
          transport(bind, advertise, root),
          session(transport.incarnation()), publisher(std::move(publish)), native_writer(std::move(native)),
          release_check(std::move(release)), reconcile(std::move(recover)) {
        {
            const auto identity = root / "worker.id";
            if (!fs::exists(identity)) {
                const auto temporary = root / ("worker-id-" + session + ".tmp");
                { std::ofstream out(temporary); out << token() << '\n'; require(bool(out), "cannot write Worker identity"); }
                publish_local_file(temporary, identity);
                fs::remove(temporary);
            }
            require(fs::is_regular_file(fs::symlink_status(identity)) && fs::file_size(identity) == 33,
                "invalid persistent Worker identity");
            std::ifstream in(identity); in >> stable_worker_id; in >> std::ws;
            require(in.eof() && stable_worker_id.size() == 32 &&
                stable_worker_id.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid persistent Worker identity");
        }
        session_root = root / ("session-" + session);
        fs::create_directories(session_root / "tasks");
        {
            std::ofstream marker(session_root / "exclusive-root-v1");
            marker << session << '\n'; marker.close(); require(bool(marker), "cannot mark locked Worker session");
        }
        node = std::make_unique<WorkerNode>(session_root);
        transport.set_rpc_handler([this](uint8_t command, const std::string &payload) {
            return handle(command, payload);
        }, [this] { std::lock_guard<std::mutex> lock(mutex); return total_executions; });
    }

    // Caller holds mutex. Active threads own their directories until unwind ends.
    bool reap_query(const std::string &query) {
        bool drained = true;
        for (auto it = entries.begin(); it != entries.end();) {
            auto &entry = *it->second;
            if (entry.request.spec.identity.query_id != query) { ++it; continue; }
            if (entry.active) { drained = false; ++it; continue; }
            const auto prefix = it->first + (entry.request.spec.operation == TaskOperation::LocalPlan ? "-port-" : "-part-");
            transport.erase_artifacts(prefix);
            // On failure preserve the entry and the query fence for an explicit retry.
            fs::remove_all(session_root / "tasks" / it->first);
            it = entries.erase(it);
        }
        return drained;
    }

    RpcResponse handle(uint8_t command, const std::string &payload) {
        RpcResponse response;
        const auto reply = [&](uint8_t status, const std::string &text) { response = {status, text}; };
        if (command == timings_command) {
            require(payload.empty(), "Worker timing endpoint required");
            WorkerTimings snapshot;
            { std::lock_guard<std::mutex> lock(mutex); snapshot = timing_totals; }
            struct rusage usage{};
            require(getrusage(RUSAGE_SELF, &usage) == 0, "cannot read Worker process CPU counters");
            const auto cpu_ns = [](const timeval &value) {
                return static_cast<uint64_t>(value.tv_sec) * 1000000000ULL +
                    static_cast<uint64_t>(value.tv_usec) * 1000ULL;
            };
            reply(0, "CSPARK_WORKER_TIMINGS 3 " + std::to_string(snapshot.completed_attempts) + " " +
                std::to_string(snapshot.total_ns) + " " + std::to_string(snapshot.input_fetch_ns) + " " +
                std::to_string(snapshot.task_execute_ns) + " " + std::to_string(snapshot.publication_ns) + " " +
                std::to_string(snapshot.source_fetch_ns) + " " + std::to_string(snapshot.exchange_fetch_ns) + " " +
                std::to_string(snapshot.unknown_fetch_ns) + " " + std::to_string(snapshot.source_bytes) + " " +
                std::to_string(snapshot.exchange_bytes) + " " + std::to_string(snapshot.unknown_bytes) + " " +
                std::to_string(cpu_ns(usage.ru_utime)) + " " + std::to_string(cpu_ns(usage.ru_stime)));
            return response;
        }
        std::istringstream in(payload);
        if (quoted(in) != session) { reply(2, "worker incarnation changed"); return response; }
        in >> std::ws;
        std::string rest((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        if (command == inventory_command) {
            require(rest.empty(), "inventory request has trailing data");
            std::ostringstream out;
            out << "CSPARK_WORKER_INVENTORY 1 " << std::quoted(stable_worker_id) << ' '
                << std::quoted(DuckDBExecutor::version()) << " 2 6 \"duckdb_hash_1_4_3\" "
                << execution_slots << ' ' << node->resources().threads << ' '
                << node->resources().memory_bytes;
            std::lock_guard<std::mutex> lock(mutex);
            std::vector<std::string> active;
            for (const auto &item : entries)
                if (item.second->active || item.second->state == "queued") active.push_back(item.first);
            out << ' ' << active.size();
            for (const auto &key : active) out << ' ' << std::quoted(key);
            reply(0, out.str()); return response;
        }
        if (command == capacity_command) {
            require(rest.empty(), "capacity request has trailing data");
            std::lock_guard<std::mutex> lock(mutex);
            uint32_t running = 0;
            for (const auto &entry : entries) running += entry.second->state == "running";
            reply(0, std::to_string(execution_slots) + " " + std::to_string(running) + " " + std::to_string(queue.size()));
            return response;
        }
        if (command == close_query_command) {
            std::istringstream query_input(rest);
            const auto query = quoted(query_input); finish(query_input);
            remote_task_key({query, 0, 0, 0});
            std::lock_guard<std::mutex> lock(mutex);
            closed_queries.insert(query);
            for (auto &item : entries) {
                auto &entry = *item.second;
                if (entry.request.spec.identity.query_id != query) continue;
                entry.cancelled = true;
                entry.publication_stop = true;
                if (entry.executor) entry.executor->request_stop();
                if (entry.state == "queued") entry.state = "cancelled";
            }
            queue.erase(std::remove_if(queue.begin(), queue.end(), [&](const auto &entry) {
                return entry->request.spec.identity.query_id == query;
            }), queue.end());
            reply(0, reap_query(query) ? "closed" : "draining"); return response;
        }
        if (command == release_publication_command || command == release_previous_command ||
            command == reconcile_publication_command || command == reconcile_previous_command) {
            const bool recovering = command == reconcile_publication_command || command == reconcile_previous_command;
            require(recovering ? bool(reconcile) : bool(release_check), "publication lifecycle handler unavailable");
            std::istringstream input(rest);
            const bool previous = command == release_previous_command || command == reconcile_previous_command;
            const auto target_session = previous ? quoted(input) : session;
            require(valid_key(target_session) && (!previous || target_session != session), "invalid previous incarnation");
            const auto query = quoted(input), key = quoted(input); finish(input);
            remote_task_key({query, 0, 0, 0}); require(valid_key(key), "invalid release key");
            std::lock_guard<std::mutex> release_lock(release_mutex);
            const auto release_root = root / ("session-" + target_session);
            if (previous) {
                std::ifstream marker(release_root / "exclusive-root-v1");
                std::string owner; marker >> owner;
                require(owner == target_session && root_lock.fd >= 0, "previous session lacks exclusive-root provenance");
            } else {
                std::lock_guard<std::mutex> lock(mutex);
                require(closed_queries.count(query) && reap_query(query), "query must be closed and drained");
            }
            const auto recovery = release_root / "publications" / key;
            const auto garbage = release_root / "publications" / ("released-" + key);
            require(!recovering || fs::exists(recovery), "publication recovery evidence missing");
            if (fs::exists(recovery)) {
                const auto request_path = recovery / "request.remote";
                require(fs::file_size(request_path) <= 1048576, "publication request too large");
                std::ifstream saved(request_path);
                const std::string canonical((std::istreambuf_iterator<char>(saved)), {});
                const auto task = decode_remote_task(canonical);
                require(task.publication && task.spec.identity.query_id == query &&
                    remote_task_key(task.spec.identity) == key, "publication release identity mismatch");
                if (recovering) {
                    reconcile(recovery / "data.parquet", *task.publication);
                    reply(0, "reconciled"); return response;
                }
                release_check(recovery / "data.parquet", *task.publication);
                require(!fs::exists(garbage), "publication release marker conflict");
                fs::rename(recovery, garbage);
            }
            // Renamed directories were already authorized; retries finish partial deletion.
            fs::remove_all(garbage);
            reply(0, "released"); return response;
        }
        if (command == submit_command) {
            auto request = decode_remote_task(rest);
            require(request.native_write.empty() || bool(native_writer), "native writer unavailable");
            require(!request.publication || bool(publisher), "table publisher unavailable");
            auto canonical = encode_remote_task(request);
            const auto key = remote_task_key(request.spec.identity);
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (stopping) { reply(2, "Worker stopping"); return response; }
                if (cluster_managed && cluster_registration.empty()) { reply(3, "worker registration pending"); return response; }
                if (cluster_managed && request.registration != cluster_registration) { reply(2, "cluster registration changed"); return response; }
                require(!closed_queries.count(request.spec.identity.query_id), "query is closed");
                const auto existing = entries.find(key);
                if (existing != entries.end()) {
                    require(existing->second->canonical == canonical, "same attempt submitted with different payload");
                } else {
                    uint32_t running = 0;
                    for (const auto &item : entries) running += item.second->state == "running";
                    if (running + queue.size() >= execution_slots) { reply(3, "worker execution capacity busy"); return response; }
                    require(entries.size() < 4096, "worker attempt registry full; cleanup required");
                    auto entry = std::make_shared<Entry>();
                    entry->request = std::move(request);
                    entry->canonical = std::move(canonical);
                    entries[key] = entry;
                    queue.push_back(entry);
                    task_ready.notify_one();
                }
            }
            reply(0, "accepted");
            return response;
        }
        if (command == cancel_command) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = entries.find(rest);
            if (found == entries.end()) { reply(2, "unknown task attempt"); return response; }
            auto &entry = *found->second;
            if (entry.cancelled) { reply(0, "accepted"); return response; }
            if (entry.state != "queued" && entry.state != "running") { reply(0, "terminal"); return response; }
            entry.cancelled = true;
            entry.publication_stop = true;
            if (entry.executor) entry.executor->request_stop();
            if (entry.state == "queued") {
                queue.erase(std::remove(queue.begin(), queue.end(), found->second), queue.end());
                entry.state = "cancelled";
            }
            reply(0, "accepted"); return response;
        }
        if(command==attempt_timings_command) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found=entries.find(rest);require(found!=entries.end(),"unknown timing attempt");
            const auto &entry=*found->second;const auto &t=entry.measurement;
            std::ostringstream out;
            out << "CSPARK_ATTEMPT_TIMINGS 1 " << entry.measurement_ready << ' ' << entry.started_ms << ' ' << entry.finished_ms
                << ' ' << t.total_ns << ' ' << t.input_fetch_ns << ' ' << t.task_execute_ns << ' ' << t.publication_ns;
            reply(0,out.str());return response;
        }
        if (command == profile_command) {
            std::string data;
            {
                // Keep cleanup from removing the file during this bounded read.
                std::lock_guard<std::mutex> lock(mutex);
                const auto found = entries.find(rest);
                require(found != entries.end() && found->second->state == "succeeded", "profile attempt unavailable");
                const auto path = session_root / "tasks" / remote_task_key(found->second->request.spec.identity) /
                    "output" / "compute-profile.json";
                if (fs::exists(path)) {
                    require(fs::is_regular_file(fs::symlink_status(path)), "invalid profile file");
                    const auto size = fs::file_size(path);
                    require(size > 0 && size <= metadata_limit, "profile exceeds metadata limit");
                    data.resize(static_cast<size_t>(size));
                    std::ifstream source(path, std::ios::binary);
                    source.read(data.data(), static_cast<std::streamsize>(size));
                    require(bool(source) && source.peek() == EOF, "profile file changed");
                }
            }
            reply(0, data);
            return response;
        }
        if (command == output_metadata_command) {
            try {
                const auto expected = decode_result_manifest(rest);
                std::shared_ptr<Entry> entry;
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto found = entries.find(remote_task_key(expected.identity));
                    require(found != entries.end() && found->second->state == "succeeded" && found->second->result &&
                        encode_result_manifest(*found->second->result) == rest, "output attempt unavailable");
                    entry = found->second;
                }
                std::ostringstream out;
                out << "CSPARK_OUTPUT_HASHES 1 " << expected.outputs.size();
                for (const auto &file : expected.outputs) {
                    const auto path = session_root / "tasks" / remote_task_key(expected.identity) / "output" /
                        output_file_name(expected.operation, file.port, file.partition);
                    const auto fingerprint = fingerprint_local_file(path);
                    require(fingerprint.bytes == file.bytes, "output size changed");
                    out << ' ' << std::quoted(fingerprint.sha256);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto found = entries.find(remote_task_key(expected.identity));
                    require(found != entries.end() && found->second == entry && entry->state == "succeeded" &&
                        !entry->cancelled, "output attempt retired");
                }
                reply(0, out.str());
            } catch (const std::exception &error) {
                reply(2, error.what());
            }
            return response;
        }
        if (command == status_command) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = entries.find(rest);
            if (found == entries.end()) { reply(2, "unknown task attempt"); return response; }
            const auto &entry = *found->second;
            std::ostringstream out;
            out << entry.state << ' ' << entry.executions << ' ' << std::quoted(entry.detail) << ' '
                << std::quoted(entry.result ? encode_result_manifest(*entry.result) : "");
            if (entry.state == "fetch_failed") out << ' ' << *entry.failed_input;
            reply(0, out.str());
            return response;
        }
        throw std::runtime_error("unknown RPC command");
    }

    void execute(const std::shared_ptr<Entry> &entry) {
        AttemptMeasurement measurement{timing_totals,mutex,entry->measurement,entry->measurement_ready,entry->finished_ms,{}};
        auto check_cancel = [&] {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
        };
        check_cancel();
        const auto key = remote_task_key(entry->request.spec.identity);
        const auto folder = session_root / "tasks" / key;
        fs::create_directories(folder / "inputs");
        auto spec = entry->request.spec;
        spec.output_directory = folder / "output";
        {
            PhaseTimer phase{measurement.value.input_fetch_ns};
            for (size_t i = 0; i < entry->request.files.size(); ++i) {
                check_cancel();
                if (!spec.inputs[i].uri.empty() || spec.inputs[i].empty) continue;
                const auto &file = entry->request.files[i];
                auto &fetch_ns = file.origin == InputOrigin::CoordinatorSource ? measurement.value.source_fetch_ns :
                    (file.origin == InputOrigin::ExchangeOutput ? measurement.value.exchange_fetch_ns : measurement.value.unknown_fetch_ns);
                auto &fetch_bytes = file.origin == InputOrigin::CoordinatorSource ? measurement.value.source_bytes :
                    (file.origin == InputOrigin::ExchangeOutput ? measurement.value.exchange_bytes : measurement.value.unknown_bytes);
                PhaseTimer input_timer{fetch_ns};
                const auto destination = folder / "inputs" / (std::to_string(i) + ".parquet");
                ShuffleReader{}.fetch(static_cast<uint32_t>(i), file, destination, check_cancel);
                fetch_bytes += file.bytes; // Completed logical fetch only, not failed partial transfers.
                spec.inputs[i].path = destination;
            }
        }
        write_task_spec(folder / "execution.task", spec);
        auto executor = node->open_task();
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
            entry->executor = executor;
        }
        const auto &task_resources = node->resources();
        // Local diagnostics validate the settings of the actual Worker-owned shared instance.
        // No resource metadata is added to the public RPC/task protocol.
        std::string settings_check = "SELECT 1 WHERE current_setting('threads') = " +
            std::to_string(task_resources.threads) + " AND current_setting('memory_limit') = " +
            "format_bytes(" + std::to_string(task_resources.memory_bytes) + ")";
        if (task_resources.max_temp_bytes)
            settings_check += " AND current_setting('max_temp_directory_size') = format_bytes(" +
                              std::to_string(*task_resources.max_temp_bytes) + ")";
        const auto verified = executor->query(settings_check);
        require(verified.rows == 1, "task DuckDB resource setting mismatch");
        std::ofstream resource_record(folder / "resources.txt");
        resource_record << "threads " << task_resources.threads << "\nmemory_bytes "
                        << task_resources.memory_bytes << "\n";
        if (task_resources.max_temp_bytes)
            resource_record << "max_temp_bytes " << *task_resources.max_temp_bytes << "\n";
        resource_record.close();
        require(bool(resource_record), "cannot record task resource settings");
        {
            PhaseTimer phase{measurement.value.task_execute_ns};
            node->execute(spec, *executor);
        }
        auto result = accept_result(spec);
        if (!entry->request.native_write.empty()) {
            PhaseTimer phase{measurement.value.publication_ns};
            check_cancel();
            require(result.outputs.size() == 1, "native write requires one output");
            native_writer(result.outputs[0].path, spec.identity, entry->request.native_write, &entry->publication_stop);
            check_cancel();
        }
        if (entry->request.publication) {
            PhaseTimer phase{measurement.value.publication_ns};
            check_cancel();
            require(result.outputs.size() == 1, "table publication requires one output");
            // Keep recovery bytes outside ephemeral task cleanup, including on cancellation.
            const auto recovery = session_root / "publications" / key;
            fs::create_directories(recovery);
            const auto source = recovery / "data.parquet";
            publish_local_file(result.outputs[0].path, source);
            const auto request_staging = recovery / "request.remote.tmp";
            { std::ofstream out(request_staging); out << entry->canonical; out.close();
              require(bool(out), "cannot stage publication request"); }
            publish_local_file(request_staging, recovery / "request.remote");
            check_cancel();
            publisher(source, *entry->request.publication, &entry->publication_stop);
        }
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
            for (auto &file : result.outputs) {
                const auto object = key + output_suffix(result.operation, file.port, file.partition);
                transport.publish(object, file.path);
                file.path = fs::path("/objects") / object;
            }
            entry->result = std::move(result);
            entry->state = "succeeded";
        }
    }

    void start() {
        for (uint32_t i = 0; i < execution_slots; ++i) execution_threads.emplace_back([this] {
            while (true) {
                std::shared_ptr<Entry> entry;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    task_ready.wait(lock, [&] { return stopping || !queue.empty(); });
                    if (stopping) return;
                    entry = queue.front(); queue.pop_front();
                    entry->started_ms=wall_ms();entry->state = "running"; entry->active = true; ++entry->executions; ++total_executions;
                }
                try { execute(entry); }
                catch (const FetchFailure &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "fetch_failed";
                    entry->failed_input = error.input; entry->detail = error.what();
                } catch (const NetworkError &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "lost"; entry->detail = error.what();
                } catch (const std::exception &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "failed"; entry->detail = error.what();
                }
                // Disconnect the task before removing its private files; keep the Worker database.
                // Keep the deduplication entry so a delayed submit cannot restart it.
                bool cancelled;
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->executor.reset();
                    cancelled = entry->cancelled;
                }
                if (cancelled) {
                    std::error_code ignored;
                    fs::remove_all(session_root / "tasks" / remote_task_key(entry->request.spec.identity), ignored);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->active = false;
                    const auto &query = entry->request.spec.identity.query_id;
                    if (closed_queries.count(query)) {
                        try { reap_query(query); }
                        catch (const fs::filesystem_error &error) {
                            entry->detail = std::string("query cleanup failed: ") + error.what();
                        }
                    }
                }
            }
        });
        transport.start();
    }
    ~Impl() {
        {
            // Serialize the predicate update with condition-variable waiters so
            // notification cannot fall between their check and wait registration.
            std::lock_guard<std::mutex> lock(mutex);
            stopping.store(true);
            for (auto &item : entries) {
                auto &entry = *item.second;
                if (entry.active || entry.state == "queued") {
                    entry.cancelled = true; entry.publication_stop = true;
                    if (entry.executor) entry.executor->request_stop();
                }
            }
            queue.clear();
        }
        transport.stop();
        task_ready.notify_all();
        transport.join();
        for (auto &thread : execution_threads) if (thread.joinable()) thread.join();
    }
};
WorkerServer::WorkerServer(Endpoint bind, std::string host, fs::path root,
                           TablePublisher publisher, TableReleaseCheck release, TableReleaseCheck reconcile, NativeTableWriter native_writer)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root), std::move(publisher), std::move(release), std::move(reconcile), std::move(native_writer))) {}
WorkerServer::~WorkerServer() = default;
Endpoint WorkerServer::endpoint() const { return impl_->transport.endpoint(); }
std::string WorkerServer::incarnation() const { return impl_->session; }
std::string WorkerServer::worker_id() const { return impl_->stable_worker_id; }
void WorkerServer::set_cluster_registration(const std::string &registration) {
    require(registration.empty() || valid_key(registration), "invalid cluster registration");
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->cluster_managed = true; impl_->cluster_registration = registration;
}
void WorkerServer::publish(const std::string &key, const fs::path &file) { impl_->transport.publish(key, file); }
void WorkerServer::start() { impl_->start(); }
void WorkerServer::wait() { impl_->transport.wait(); }
} // namespace cspark
