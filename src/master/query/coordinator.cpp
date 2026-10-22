#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/materialization.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/storage/uri.hpp"
#include <charconv>
#include <cstdlib>
#include <sys/resource.h>
#include <limits>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <map>
#include <set>
#include <sstream>
#include <thread>

namespace cspark {
namespace fs = std::filesystem;
namespace {
std::string query_token() {
    std::random_device random;
    std::ostringstream out;
    for (int i = 0; i < 4; ++i) out << std::hex << std::setw(8) << std::setfill('0') << random();
    return out.str();
}
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
struct Selected {
    ResultManifest local;
    std::vector<RemoteFile> sources;
    std::optional<PublishedTableOutput> publication;
};
}

struct NetworkCoordinator::Impl {
    struct Node {
        Endpoint endpoint; std::string incarnation; bool alive = true; uint32_t slots = 0;
        std::string registration = {}; bool schedulable = true;
        SchedulingWorker descriptor() const { return {endpoint,incarnation,registration,slots}; }
    };
    SchedulingHooks scheduling;
    void refresh_nodes() {
        if (!scheduling.discover) return;
        for (auto &node:nodes) node.schedulable=false;
        for (const auto &worker:scheduling.discover()) {
            auto found=std::find_if(nodes.begin(),nodes.end(),[&](const auto &node) {
                return node.endpoint.str()==worker.endpoint.str() && node.incarnation==worker.incarnation && node.registration==worker.registration;
            });
            if (found==nodes.end()) nodes.push_back({worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,true});
            else found->schedulable=true;
        }
    }
    fs::path job;
    std::string query = query_token();
    NetworkOptions options;
    std::unique_ptr<QueryDirectoryLease> directory_lease;
    std::optional<CoordinatorCheckpoint> recovery;
    std::unique_ptr<NetworkServer> depot;
    std::vector<Node> nodes;
    std::vector<RemoteAttempt> history;
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt;
    std::ofstream events;
    bool used = false;
    std::atomic<bool> cancelled{false};
    std::mutex terminal_mutex;
    bool terminal = false;
    bool preserve_publication_staging = false;
    bool table_mode = false;
    std::vector<ResultManifest> table_outputs;
    PrepareTablePublication prepare_publication;
    ConfirmTablePublication confirm_publication;
    uint32_t publication_stage = 0;
    std::set<std::string> publication_uris;
    std::vector<PublishedTableOutput> published_outputs;
    std::shared_ptr<DuckDBExecutor> final_executor;
    uint64_t setup_ns = 0, stages_ns = 0, final_fetch_ns = 0, finish_ns = 0;

    static uint64_t elapsed(std::chrono::steady_clock::time_point start) {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start).count());
    }

    struct ProcessCpu {
        bool available = false;
        uint64_t user_ns = 0, system_ns = 0;
    };
    static ProcessCpu process_cpu() noexcept {
        struct rusage usage{};
        if (getrusage(RUSAGE_SELF, &usage) != 0) return {};
        const auto ns = [](const timeval &value) {
            return static_cast<uint64_t>(value.tv_sec) * 1000000000ULL +
                static_cast<uint64_t>(value.tv_usec) * 1000ULL;
        };
        return {true, ns(usage.ru_utime), ns(usage.ru_stime)};
    }

    void save_timings(uint64_t cleanup_ns, uint64_t total_ns, ProcessCpu before, ProcessCpu after) noexcept {
        // Diagnostics must never change the outcome of an already published query.
        try {
            const bool available = before.available && after.available &&
                after.user_ns >= before.user_ns && after.system_ns >= before.system_ns;
            std::ofstream out(job / "coordinator-timings.json");
            out << "{\"version\":2,\"setup_ns\":" << setup_ns
                << ",\"stages_ns\":" << stages_ns << ",\"final_fetch_ns\":" << final_fetch_ns
                << ",\"finish_ns\":" << finish_ns << ",\"cleanup_ns\":" << cleanup_ns
                << ",\"total_ns\":" << total_ns
                << ",\"process_cpu_available\":" << (available ? "true" : "false")
                << ",\"process_user_ns\":" << (available ? after.user_ns - before.user_ns : 0)
                << ",\"process_system_ns\":" << (available ? after.system_ns - before.system_ns : 0) << "}\n";
            out.close();
            if (!out) throw std::runtime_error("cannot save Coordinator timings");
        } catch (const std::exception &error) {
            std::cerr << "Coordinator timings unavailable: " << error.what() << '\n';
        }
    }

    void check_cancelled() const {
        if (cancelled.load()) throw Cancelled();
    }

    bool request_cancel() {
        std::lock_guard<std::mutex> lock(terminal_mutex);
        if (cancelled.load()) return true;
        if (terminal) return false;
        write_query_fence(job, query, QueryFence::Cancelled);
        cancelled.store(true);
        if (final_executor) final_executor->request_stop();
        return true;
    }

    Impl(fs::path directory, std::vector<Endpoint> workers, NetworkOptions settings, const std::string &resume_query = {}, bool resume_local_table = false, RestoreTablePublication restore_publication = {}, SchedulingHooks hooks = {})
        : scheduling(std::move(hooks)), job(fs::absolute(directory).lexically_normal()), options(settings) {
        check(!scheduling.discover || (scheduling.reserve && scheduling.release && scheduling.valid && scheduling.accept && scheduling.finish_query), "incomplete scheduling hooks");
        if (!resume_query.empty()) {
            recovery = load_coordinator_checkpoint(job, resume_query);
            check(recovery->context.has_value(), "resume requires saved execution context");
            check(recovery->fence == QueryFence::None, "query is terminal; reconcile publication instead of resuming tasks");
            const auto expected_mode = restore_publication ? QueryExecutionMode::RemoteTable :
                (resume_local_table ? QueryExecutionMode::LocalTable : QueryExecutionMode::Query);
            check(recovery->context->mode == expected_mode, "resume mode differs from saved execution mode; remote writes require Catalog recovery");
            table_mode = resume_local_table || bool(restore_publication);
            if (restore_publication) {
                auto callbacks = restore_publication(recovery->plan);
                check(bool(callbacks.prepare) && bool(callbacks.confirm), "restored publication callbacks required");
                prepare_publication = std::move(callbacks.prepare);
                confirm_publication = std::move(callbacks.confirm);
                for (const auto &saved : recovery->attempts)
                    if (saved.request && saved.request->publication)
                        check(publication_uris.insert(saved.request->publication->uri).second,
                              "historical publication target reused across attempts");
            }
            // Diagnostics never authorize reuse. Remove crash leftovers before validating outputs.
            fs::remove(job / "stage-statistics.txt");
            fs::remove(job / "stage-statistics.tmp");
            verify_execution_inputs(*recovery->context);
            // A crash can leave an unpublished reservation/request/selection staging file.
            // No RPC can precede publication of its reservation and request. Preserve these
            // leftovers out of the active namespace, so they cannot block a fresh attempt.
            if (fs::exists(job / "tasks")) {
                fs::path quarantine;
                for (const auto &entry : fs::directory_iterator(job / "tasks")) {
                    if (!is_attempt_checkpoint_staging(entry.path())) continue;
                    check(fs::is_regular_file(entry.symlink_status()), "unexpected attempt staging file type");
                    if (quarantine.empty()) {
                        quarantine = job / ("recovery-staging-" + query_token());
                        check(fs::create_directory(quarantine), "cannot create recovery staging quarantine");
                    }
                    fs::rename(entry.path(), quarantine / entry.path().filename());
                }
            }
            if (table_mode) {
                const auto output = job / "table-output";
                check(!fs::exists(output / "selected.txt") && !fs::exists(output / "selected-remote.txt"),
                      "handoff marker exists without publication fence; reconcile instead");
                std::vector<fs::path> leftovers;
                if (fs::exists(output)) {
                    check(fs::is_directory(fs::symlink_status(output)), "invalid partial handoff directory");
                    leftovers.push_back(output);
                }
                if (fs::exists(job / "remote-table-selected.tmp")) leftovers.push_back(job / "remote-table-selected.tmp");
                if (fs::exists(job / "table-selected.tmp")) leftovers.push_back(job / "table-selected.tmp");
                for (const auto &saved : recovery->attempts) {
                    const auto temporary = job / (task_name(saved.identity) + ".manifest.tmp");
                    if (fs::exists(temporary)) leftovers.push_back(temporary);
                }
                if (!leftovers.empty()) {
                    const auto quarantine = job / ("recovery-handoff-" + query_token());
                    check(fs::create_directory(quarantine), "cannot preserve partial handoff");
                    for (const auto &path : leftovers) fs::rename(path, quarantine / path.filename());
                }
            }
            query = resume_query; options = recovery->context->options; next_attempt = recovery->next_attempt;
            for (const auto &saved : recovery->attempts) {
                history.push_back({saved.identity, saved.worker,
                    saved.invalidated ? "invalidated" : (saved.selected ? "selected" : "unconfirmed"), "restored from checkpoint"});
                if (std::none_of(workers.begin(), workers.end(), [&](const auto &endpoint) { return endpoint.str() == saved.worker.str(); }))
                    workers.push_back(saved.worker);
            }
        }
        check((!workers.empty() || scheduling.discover) && options.max_attempts > 0 && options.max_attempts <= 1000 &&
              options.rpc_timeout_ms > 0 && options.rpc_timeout_ms <= 60000 &&
              options.task_timeout_ms > 0 && options.task_timeout_ms <= 3600000 &&
              options.admission_timeout_ms > 0 && options.admission_timeout_ms <= 3600000, "invalid workers/retry/timeout settings");
        std::set<std::string> endpoints;
        for (const auto &worker : workers) check(endpoints.insert(worker.str()).second, "duplicate worker endpoint");
        if (!recovery) {
            fs::create_directories(job.parent_path());
            check(fs::create_directory(job), "job directory already exists");
            directory_lease = std::make_unique<QueryDirectoryLease>(job, query, true);
        }
        events.open(job / "events.log", recovery ? std::ios::app : std::ios::out);
        check(bool(events), "cannot create event log");
        depot = std::make_unique<NetworkServer>(Endpoint{"0.0.0.0", recovery ? recovery->context->depot.port : static_cast<uint16_t>(0)}, options.advertise_host, job / "depot");
        depot->start();
        for (const auto &endpoint : workers) {
            try {
                NetworkClient client(endpoint, options.rpc_timeout_ms);
                const auto incarnation = client.health();
                nodes.push_back({endpoint, incarnation, true, client.capacity(incarnation).slots});
            }
            catch (const NetworkError &) { nodes.push_back({endpoint, {}, false}); }
        }
        bool alive = false;
        for (const auto &node : nodes) alive |= node.alive;
        refresh_nodes();
        check(alive || recovery.has_value() || scheduling.discover, "no reachable workers");
        if (recovery) check(depot->endpoint().str() == recovery->context->depot.str(), "original depot address not restored");
    }

    void record(size_t index, const std::string &state, const std::string &detail = {}) {
        auto &attempt = history.at(index);
        attempt.state = state; attempt.detail = detail;
        events << std::quoted(query) << ' ' << task_name(attempt.identity) << ' ' << attempt.worker.str()
               << ' ' << state << ' ' << std::quoted(detail) << std::endl;
        check(bool(events), "cannot write event log");
        std::cout << "network " << task_name(attempt.identity) << " worker=" << attempt.worker.str()
                  << " state=" << state << (detail.empty() ? "" : " detail=" + detail) << std::endl;
    }

    void collect_profile(const TaskIdentity &identity, const Endpoint &worker, const std::string &incarnation) noexcept {
        const auto setting = std::getenv("CSPARK_PROFILE_TASKS");
        if (!setting || std::string(setting) != "1") return;
        try {
            const auto target = job / "profiles" / (task_name(identity) + ".json");
            if (fs::exists(target)) return; // Preserve an earlier diagnostic; never use it as recovery evidence.
            const auto data = NetworkClient(worker, options.rpc_timeout_ms).profile(incarnation, identity);
            if (data.empty()) return;
            fs::create_directories(job / "profiles");
            const auto temporary = target.string() + ".tmp";
            std::ofstream out(temporary, std::ios::binary);
            out.write(data.data(), static_cast<std::streamsize>(data.size()));
            out.close();
            check(bool(out), "cannot save task profile");
            fs::rename(temporary, target);
        } catch (const std::exception &error) {
            std::cerr << "profile unavailable " << task_name(identity) << ": " << error.what() << '\n';
        }
    }

    Selected mirror(const RemoteTask &request, size_t node_index, const ResultManifest &result) {
        check_cancelled();
        const auto &spec = request.spec;
        check(result.identity == spec.identity && result.operation == spec.operation, "result identity/operation mismatch");
        const bool partial = partitions_output(spec.operation);
        check(result.outputs.size() == (partial ? spec.partition_count : 1), "incomplete remote partitions");
        std::set<uint32_t> partitions;
        std::set<std::string> keys;
        for (const auto &file : result.outputs) {
            check(partitions.insert(file.partition).second && keys.insert(file.path.filename().string()).second,
                  "duplicate remote output");
            check(partial ? file.partition < spec.partition_count : file.partition == spec.output_partition,
                  "unexpected remote partition");
            check(file.path.parent_path() == "/objects" && file.path.filename().string() ==
                  remote_task_key(spec.identity) + "-part-" + std::to_string(file.partition), "unexpected artifact key");
        }
        if (request.publication) {
            check(result.outputs.size() == 1 && bool(confirm_publication), "invalid publication result");
            const auto &file = result.outputs.front();
            const auto digest = confirm_publication(*request.publication, file);
            check(digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos,
                "invalid confirmed publication digest");
            Selected selected{result, {}, PublishedTableOutput{spec.identity, *request.publication, file.rows, file.bytes, digest, nodes[node_index].endpoint, nodes[node_index].incarnation}};
            return selected;
        }
        const auto directory = job / "mirror" / remote_task_key(spec.identity);
        fs::create_directories(directory);
        Selected selected{result, {}, {}};
        for (auto &file : selected.local.outputs) {
            check_cancelled();
            const auto key = file.path.filename().string();
            const auto destination = directory / ("part-" + std::to_string(file.partition) + ".parquet");
            NetworkClient(nodes[node_index].endpoint, std::max(3000, options.rpc_timeout_ms)).download(key, file.bytes, destination);
            const auto backup_key = "mirror-" + key;
            depot->publish(backup_key, destination);
            selected.sources.push_back({nodes[node_index].endpoint, key, file.bytes, depot->endpoint(), backup_key, InputOrigin::ExchangeOutput});
            file.path = destination;
        }
        write_result_manifest(directory / "manifest.txt", selected.local);
        auto local_spec = spec;
        local_spec.output_directory = directory;
        selected.local = accept_result(local_spec);
        return selected;
    }

    using RepairInput = std::function<RemoteTask(const RemoteTask &, uint32_t)>;
    std::vector<Selected> stage(std::vector<RemoteTask> requests, const RepairInput &repair) {
        struct Running {
            uint32_t tries = 0;
            size_t node = 0, history_index = 0;
            bool active = false, submitted = false;
            std::chrono::steady_clock::time_point next_submit;
            std::chrono::steady_clock::time_point deadline;
            std::chrono::steady_clock::time_point waiting_since = std::chrono::steady_clock::now();
            std::optional<Selected> selected;
        };
        std::vector<Running> running(requests.size());
        std::vector<uint32_t> occupied(nodes.size(), 0);
        const auto started = std::chrono::steady_clock::now();
        auto lose = [&](size_t i, const std::string &detail) {
            auto &state = running[i];
            nodes[state.node].alive = false;
            // Unknown completion retains the global reservation until query close
            // or membership expiry. Do not make capacity available speculatively.
            if (scheduling.discover) {
                try { NetworkClient(nodes[state.node].endpoint,options.rpc_timeout_ms).cancel(
                    nodes[state.node].incarnation,requests[i].spec.identity); } catch (const std::exception &) {}
            }
            state.waiting_since=std::chrono::steady_clock::now();
            --occupied[state.node];
            state.active = false; state.submitted = false;
            record(state.history_index, "lost", detail);
            check(state.tries < options.max_attempts, "attempt limit reached for task " + std::to_string(i));
        };
        while (true) {
            check_cancelled();
            refresh_nodes(); occupied.resize(nodes.size(),0);
            bool done = true;
            for (size_t i = 0; i < requests.size(); ++i) {
                check_cancelled();
                auto &state = running[i];
                if (state.selected) continue;
                done = false;
                auto &request = requests[i];
                if (!state.active) {
                    check(state.tries < options.max_attempts, "attempt limit reached");
                    auto &attempt = next_attempt[{request.spec.identity.stage_id, request.spec.identity.task_id}];
                    check(attempt < options.max_attempts, "attempt limit reached during lineage recovery");
                    request.spec.identity.attempt_id = attempt;
                    size_t selected = nodes.size();
                    for (size_t offset = 0; offset < nodes.size(); ++offset) {
                        const auto candidate = (i + state.tries + offset) % nodes.size();
                        if (nodes[candidate].alive && nodes[candidate].schedulable && occupied[candidate] < nodes[candidate].slots &&
                            (!scheduling.reserve || scheduling.reserve(nodes[candidate].descriptor(),request.spec.identity))) {
                            selected = candidate; break;
                        }
                    }
                    if (!scheduling.discover)
                        check(std::any_of(nodes.begin(), nodes.end(), [](const auto &node) { return node.alive; }), "no live workers remain");
                    if (selected == nodes.size()) {
                        if (scheduling.discover) check(std::chrono::steady_clock::now()-state.waiting_since <
                            std::chrono::milliseconds(options.admission_timeout_ms),"cluster capacity wait deadline exceeded");
                        continue;
                    }
                    state.node = selected; ++attempt;
                    request.registration = nodes[selected].registration;
                    const auto task_directory = job / "tasks";
                    reserve_attempt(task_directory, request.spec.identity, nodes[selected].endpoint, nodes[selected].incarnation);
                    if (prepare_publication && request.spec.identity.stage_id == publication_stage) {
                        request.publication = prepare_publication(request.spec.identity);
                        check(publication_uris.insert(request.publication->uri).second,
                            "publication target reused across attempts");
                    }
                    ++state.tries;
                    state.history_index = history.size();
                    history.push_back({request.spec.identity, nodes[selected].endpoint, "pending", {}});
                    record(state.history_index, "pending");
                    save_attempt_request(task_directory, request);
                    state.active = true; ++occupied[selected];
                    state.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options.admission_timeout_ms);
                }
                if (!state.submitted) {
                    if (scheduling.valid && !scheduling.valid(nodes[state.node].descriptor())) {
                        lose(i, "cluster membership expired before admission"); continue;
                    }
                    if (std::chrono::steady_clock::now() < state.next_submit) continue;
                    check(std::chrono::steady_clock::now() < state.deadline, "worker capacity wait deadline exceeded");
                    const auto selected = state.node;
                    // A lost submit reply is ambiguous. Resend the SAME attempt once;
                    // worker deduplication makes this safe, before moving to a new attempt.
                    bool submitted = false, busy = false;
                    for (int send = 0; send < 2; ++send) {
                        try {
                            // Serialize submit with cancel acceptance: no new RPC can
                            // start after request_cancel returns true.
                            std::lock_guard<std::mutex> lock(terminal_mutex);
                            check_cancelled();
                            NetworkClient(nodes[selected].endpoint, options.rpc_timeout_ms).submit(nodes[selected].incarnation, request);
                            submitted = true; break;
                        } catch (const WorkerBusy &) { busy = true; break; }
                        catch (const NetworkError &) {}
                    }
                    if (busy) {
                        if (history[state.history_index].state != "waiting_capacity") record(state.history_index, "waiting_capacity");
                        state.next_submit = std::chrono::steady_clock::now() + std::chrono::milliseconds(50);
                        continue;
                    }
                    if (!submitted) { lose(i, "submit unreachable/timeout"); continue; }
                    state.submitted = true;
                    state.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options.task_timeout_ms);
                    record(state.history_index, "running");
                }
                try {
                    if (std::chrono::steady_clock::now() > state.deadline) {
                        lose(i, "task deadline exceeded"); continue;
                    }
                    if (scheduling.valid && !scheduling.valid(nodes[state.node].descriptor()))
                        throw NetworkError("cluster membership expired or replaced");
                    auto status = NetworkClient(nodes[state.node].endpoint, options.rpc_timeout_ms)
                                      .status(nodes[state.node].incarnation, request.spec.identity);
                    if (status.state == "succeeded") {
                        check(status.result.has_value(), "successful status missing manifest");
                        auto selected_result = mirror(request, state.node, *status.result);
                        std::vector<std::string> output_hashes;
                        if (selected_result.publication) output_hashes.push_back(selected_result.publication->sha256);
                        else for (const auto &file : selected_result.local.outputs) {
                            const auto fingerprint = fingerprint_local_file(file.path);
                            check(fingerprint.bytes == file.bytes, "selected mirror size changed");
                            output_hashes.push_back(fingerprint.sha256);
                        }
                        const auto publish = [&] {
                            save_attempt_selection(job / "tasks", *status.result,
                                selected_result.publication ? selected_result.publication->sha256 : std::string{}, output_hashes);
                            state.selected = std::move(selected_result);
                        };
                        if (scheduling.accept) {
                            if (!scheduling.accept(nodes[state.node].descriptor(),publish))
                                throw NetworkError("late result belongs to an expired registration");
                            scheduling.release(nodes[state.node].descriptor(),request.spec.identity);
                        } else publish();
                        --occupied[state.node];
                        record(state.history_index, "selected");
                        collect_profile(request.spec.identity, nodes[state.node].endpoint, nodes[state.node].incarnation);
                    } else if (status.state == "fetch_failed") {
                        check(status.failed_input && *status.failed_input < request.files.size(), "invalid failed input index");
                        record(state.history_index, "fetch_failed", status.detail);
                        if (scheduling.release) scheduling.release(nodes[state.node].descriptor(),request.spec.identity);
                        --occupied[state.node];
                        state.active = false; state.submitted = false;
                        check(next_attempt.at({request.spec.identity.stage_id, request.spec.identity.task_id}) < options.max_attempts,
                              "attempt limit reached after fetch failure");
                        request = repair(request, *status.failed_input);
                        occupied.resize(nodes.size(), 0);
                    } else if (status.state == "failed") {
                        record(state.history_index, "failed", status.detail);
                        throw std::runtime_error("remote task error: " + status.detail);
                    } else if (status.state == "lost") {
                        lose(i, status.detail);
                    } else check(status.state == "queued" || status.state == "running", "unknown remote task state");
                } catch (const NetworkError &error) { check_cancelled(); lose(i, error.what()); }
            }
            if (done) break;
            check(std::chrono::steady_clock::now() - started <
                  std::chrono::milliseconds(static_cast<int64_t>(options.task_timeout_ms + options.admission_timeout_ms + options.rpc_timeout_ms * 8) *
                                            options.max_attempts * (requests.size() + 1)), "stage deadline exceeded");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        std::vector<Selected> selected;
        for (auto &state : running) selected.push_back(std::move(*state.selected));
        return selected;
    }

    fs::path execute(const ExecutionPlan &plan) {
        auto phase_start = std::chrono::steady_clock::now();
        check_cancelled();
        check(!used, "coordinator instances run one query only");
        const auto order = validate_plan(plan);
        if (table_mode) {
            const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == plan.result_stage; });
            check(sink != plan.stages.end() && sink->operation == TaskOperation::WriteTable && plan.result_sql == "SELECT * FROM input",
                "table handoff requires WriteTable result stage and identity final projection");
        }
        if (prepare_publication) {
            publication_stage = plan.result_stage;
            for (const auto &stage : plan.stages) for (const auto &task : stage.tasks)
                for (const auto &input : task.inputs)
                    check(!input.producer || input.producer->stage_id != publication_stage,
                        "published result stage cannot feed another stage");
        }
        // Preflight every external source before any worker task is submitted.
        std::map<fs::path, RemoteFile> external;
        for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) {
            for (const auto &input : task.inputs) {
                if (input.producer || input.empty || !input.uri.empty() || external.count(input.file)) continue;
                check(fs::is_regular_file(input.file), "missing input: " + input.file.string());
                const auto key = "input-" + query + '-' + std::to_string(external.size());
                external.emplace(input.file, RemoteFile{depot->endpoint(), key, fs::file_size(input.file), {}, {}, InputOrigin::CoordinatorSource});
            }
        }
        used = true;
        if (!recovery) {
            save_plan(job / "execution.plan", plan, query);
            save_execution_context(job, query, plan, options,
                prepare_publication ? QueryExecutionMode::RemoteTable : (table_mode ? QueryExecutionMode::LocalTable : QueryExecutionMode::Query),
                depot->endpoint());
            { std::ofstream out(job / "plan.txt"); out << describe_plan(plan); check(bool(out), "cannot save execution plan"); }
        } else check(encode_plan(plan, query) == encode_plan(recovery->plan, query), "resume plan differs from original");
        for (const auto &entry : external) depot->publish(entry.second.key, entry.first);
        setup_ns = elapsed(phase_start);
        phase_start = std::chrono::steady_clock::now();
        std::map<uint32_t, std::vector<Selected>> completed;
        MaterializationState materializations(plan, query, fingerprint_local_file(job / "execution.plan").sha256);
        // Reconstructed from verified selections on resume, never read as recovery evidence.
        std::ofstream materialization_events(job / "materializations.log", std::ios::out);
        check(bool(materialization_events), "cannot open materialization events");
        materialization_events << "cspark_materializations 1\nvalidity coordinator_execution_only\n";
        struct CloseMaterializations {
            std::ofstream &log;
            ~CloseMaterializations() { log << "closed\n"; log.flush(); }
        } close_materializations{materialization_events};
        auto commit_materialization = [&](uint32_t id) {
            const auto planned = std::find_if(plan.stages.begin(), plan.stages.end(),
                [&](const auto &s) { return s.id == id; });
            if (planned->operation == TaskOperation::WriteTable) return;
            std::vector<ResultManifest> selected;
            for (const auto &item : completed.at(id)) selected.push_back(item.local);
            const auto &value = materializations.commit(id, selected);
            materialization_events << "ready " << id << " generation " << value.generation << '\n'
                << encode_stage_statistics(value.statistics);
            materialization_events.flush();
            check(bool(materialization_events), "cannot publish materialization event");
        };
        auto invalidate_materialization = [&](const TaskIdentity &identity) {
            if (materializations.invalidate(identity)) {
                materialization_events << "invalidated " << identity.stage_id << ' ' << identity.task_id
                    << ' ' << identity.attempt_id << '\n';
                materialization_events.flush();
                check(bool(materialization_events), "cannot invalidate materialization event");
            }
        };
        auto find_stage = [&](uint32_t id) -> const PlanStage & {
            const auto found = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &item) { return item.id == id; });
            check(found != plan.stages.end(), "lineage stage missing"); return *found;
        };
        auto find_task = [&](const PlanStage &planned, uint32_t id) -> const PlanTask & {
            const auto found = std::find_if(planned.tasks.begin(), planned.tasks.end(), [&](const auto &item) { return item.id == id; });
            check(found != planned.tasks.end(), "lineage task missing"); return *found;
        };
        auto make_request = [&](const PlanStage &planned, const PlanTask &task) {
                RemoteTask request;
                request.spec.identity = {query, planned.id, task.id, 0};
                request.spec.operation = planned.operation;
                request.spec.local_sql = planned.local_sql;
                request.spec.partition_key = planned.partition_key;
                request.spec.right_input_schema = planned.right_input_schema;
                if (explicit_schema(planned.operation)) {
                    request.spec.input_schema = planned.input_schema; request.spec.output_schema = planned.output_schema;
                }
                request.spec.partition_count = plan.partition_count;
                request.spec.output_partition = task.output_partition;
                request.spec.left_input_count = task.left_input_count;
                request.spec.output_directory = "/network/output";
                for (const auto &input : task.inputs) {
                    if (!input.uri.empty() || input.empty) {
                        request.spec.inputs.push_back({{}, 0, input.uri, input.empty});
                        request.files.push_back({}); continue;
                    }
                    RemoteFile file;
                    if (!input.producer) file = external.at(input.file);
                    else {
                        const auto ref = *input.producer;
                        const auto *materialized = materializations.ready(ref.stage_id);
                        check(materialized, "parent dataset is not materialized");
                        const auto &producers = completed.at(ref.stage_id);
                        const auto producer = std::find_if(producers.begin(), producers.end(),
                            [&](const auto &item) { return item.local.identity.task_id == ref.task_id; });
                        check(producer != producers.end(), "selected producer missing");
                        const auto output = std::find_if(producer->local.outputs.begin(), producer->local.outputs.end(),
                            [&](const auto &item) { return item.partition == ref.partition; });
                        check(output != producer->local.outputs.end(), "selected partition missing");
                        file = producer->sources.at(static_cast<size_t>(output - producer->local.outputs.begin()));
                    }
                    request.spec.inputs.push_back({fs::path("/network") /
                        ("input-" + std::to_string(request.files.size()) + ".parquet"), file.bytes});
                    request.files.push_back(std::move(file));
                }
                return request;
        };
        RepairInput repair;
        repair = [&](const RemoteTask &failed, uint32_t index) {
            check_cancelled();
            const auto &consumer_stage = find_stage(failed.spec.identity.stage_id);
            const auto &consumer_task = find_task(consumer_stage, failed.spec.identity.task_id);
            check(index < consumer_task.inputs.size() && consumer_task.inputs[index].producer.has_value(),
                  "external input unavailable; no producer lineage to recompute");
            const auto ref = *consumer_task.inputs[index].producer;
            auto &selected = completed.at(ref.stage_id);
            auto producer = std::find_if(selected.begin(), selected.end(),
                [&](const auto &item) { return item.local.identity.task_id == ref.task_id; });
            check(producer != selected.end(), "lineage selected producer missing");
            // Another consumer may already have repaired the same producer. Rebind
            // stale requests without executing an additional producer attempt.
            const auto partition = std::find_if(producer->local.outputs.begin(), producer->local.outputs.end(),
                [&](const auto &item) { return item.partition == ref.partition; });
            check(partition != producer->local.outputs.end(), "lineage partition missing");
            const auto current_key = producer->sources.at(static_cast<size_t>(partition - producer->local.outputs.begin())).key;
            if (current_key == failed.files.at(index).key) {
                const auto &producer_stage = find_stage(ref.stage_id);
                const auto &producer_task = find_task(producer_stage, ref.task_id);
                const auto old_identity = producer->local.identity;
                invalidate_materialization(old_identity);
                invalidate_attempt_selection(job / "tasks", old_identity);
                auto replacement = stage({make_request(producer_stage, producer_task)}, repair);
                for (size_t i = 0; i < history.size(); ++i)
                    if (history[i].identity == old_identity && history[i].state == "selected")
                        record(i, "invalidated", "shuffle input unavailable; producer recomputed");
                *producer = std::move(replacement.front());
                commit_materialization(ref.stage_id);
            }
            return make_request(consumer_stage, consumer_task);
        };
        for (auto id : order) {
            check_cancelled();
            const auto &planned = find_stage(id);
            std::vector<RemoteTask> requests;
            std::vector<Selected> restored;
            for (const auto &task : planned.tasks) {
                const AttemptCheckpoint *candidate = nullptr;
                if (recovery) for (const auto &saved : recovery->attempts)
                    if (saved.identity.stage_id == id && saved.identity.task_id == task.id && saved.selected && !saved.invalidated &&
                        (!candidate || candidate->identity.attempt_id < saved.identity.attempt_id)) candidate = &saved;
                if (candidate && candidate->request && candidate->request->publication) {
                    check(bool(prepare_publication) && bool(confirm_publication), "publication recovery requires Catalog callbacks");
                    const auto expected = prepare_publication(candidate->identity);
                    const auto &original = *candidate->request->publication;
                    check(expected.catalog.str() == original.catalog.str() && expected.request_id == original.request_id &&
                          expected.uri == original.uri, "restored publication target differs from original");
                    check(candidate->selected->outputs.size() == 1, "invalid restored publication output");
                    const auto &file = candidate->selected->outputs.front();
                    check(!candidate->publication_sha256.empty() &&
                          confirm_publication(original, file) == candidate->publication_sha256,
                          "restored publication receipt differs from original");
                    restored.push_back({*candidate->selected, {}, PublishedTableOutput{candidate->identity, original,
                        file.rows, file.bytes, candidate->publication_sha256, candidate->worker, candidate->incarnation}});
                    collect_profile(candidate->identity, candidate->worker, candidate->incarnation);
                    continue;
                }
                if (candidate) {
                    auto verified = check_local_selection(job, *recovery, candidate->identity);
                    if (!verified.result) verified = fetch_remote_selection(job, *recovery, candidate->identity, options.rpc_timeout_ms);
                    if (verified.result) {
                        Selected selected{*verified.result, {}, {}};
                        for (const auto &file : selected.local.outputs) {
                            const auto key = remote_task_key(candidate->identity) + "-part-" + std::to_string(file.partition);
                            depot->publish("mirror-" + key, file.path);
                            selected.sources.push_back({candidate->worker, key, file.bytes, depot->endpoint(), "mirror-" + key, InputOrigin::ExchangeOutput});
                        }
                        restored.push_back(std::move(selected));
                        collect_profile(candidate->identity, candidate->worker, candidate->incarnation);
                        continue;
                    }
                    invalidate_attempt_selection(job / "tasks", candidate->identity);
                    for (size_t i = 0; i < history.size(); ++i)
                        if (history[i].identity == candidate->identity) record(i, "invalidated", "saved result unavailable during resume");
                }
                requests.push_back(make_request(planned, task));
            }
            auto executed = stage(std::move(requests), repair);
            for (auto &selected : executed) restored.push_back(std::move(selected));
            completed.emplace(id, std::move(restored));
            commit_materialization(id);
        }
        stages_ns = elapsed(phase_start);
        phase_start = std::chrono::steady_clock::now();
        auto &results = completed.at(plan.result_stage);
        const auto &result_stage = find_stage(plan.result_stage);
        for (auto &selected : results) {
            if (selected.publication) continue;
            while (true) {
                check_cancelled();
                bool recompute = false;
                for (size_t i = 0; i < selected.local.outputs.size(); ++i) {
                    const auto &file = selected.local.outputs[i];
                    if (fs::is_regular_file(file.path)) {
                        check(fs::file_size(file.path) == file.bytes, "final mirror size mismatch");
                        continue;
                    }
                    const auto &source = selected.sources.at(i);
                    fs::create_directories(file.path.parent_path());
                    try {
                        NetworkClient(source.owner, std::max(3000, options.rpc_timeout_ms))
                            .download(source.key, file.bytes, file.path);
                    } catch (const NetworkError &) {
                        recompute = true; break;
                    }
                }
                if (!recompute) break;
                const auto old_identity = selected.local.identity;
                invalidate_materialization(old_identity);
                invalidate_attempt_selection(job / "tasks", old_identity);
                auto replacement = stage({make_request(result_stage, find_task(result_stage, old_identity.task_id))}, repair);
                for (size_t i = 0; i < history.size(); ++i)
                    if (history[i].identity == old_identity && history[i].state == "selected")
                        record(i, "invalidated", "final mirror and remote output unavailable; task recomputed");
                selected = std::move(replacement.front());
                commit_materialization(plan.result_stage);
            }
        }
        final_fetch_ns = elapsed(phase_start);
        phase_start = std::chrono::steady_clock::now();
        const auto output = prepare_publication ? finish_remote_table(results, result_stage.output_schema) :
            (table_mode ? finish_table(results, result_stage.output_schema) : finish(results, plan.result_sql));
        finish_ns = elapsed(phase_start);
        // Publish diagnostics only after successful query publication, from the final
        // selection set (including lineage and final-fetch recomputations).
        try {
            std::ostringstream diagnostic;
            diagnostic << "cspark_stage_statistics 1\nvalidity published_query_only\n";
            const auto digest = fingerprint_local_file(job / "execution.plan").sha256;
            for (const auto &planned : plan.stages) {
                if (planned.operation == TaskOperation::WriteTable) {
                    diagnostic << "stage " << planned.id << " unsupported write_table\n";
                    continue;
                }
                std::vector<ResultManifest> manifests;
                for (const auto &item : completed.at(planned.id)) manifests.push_back(item.local);
                diagnostic << encode_stage_statistics(summarize_stage(plan, query, digest, planned.id, manifests));
            }
            const auto temporary = job / "stage-statistics.tmp";
            std::ofstream out(temporary);
            out << diagnostic.str(); out.close();
            check(bool(out), "cannot save stage statistics");
            fs::rename(temporary, job / "stage-statistics.txt");
        } catch (const std::exception &error) {
            std::error_code ignored;
            fs::remove(job / "stage-statistics.tmp", ignored);
            fs::remove(job / "stage-statistics.txt", ignored);
            std::cerr << "Stage statistics unavailable: " << error.what() << '\n';
        }
        return output;
    }

    void cleanup() noexcept {
        // Resource cleanup cannot change an already published result or query error.
        try {
            std::ofstream log(job / "cleanup.log");
            for (const auto &node : nodes) {
                if (node.incarnation.empty()) continue;
                bool closed = false;
                try {
                    for (int retry = 0; retry < 3; ++retry) {
                        closed = NetworkClient(node.endpoint, options.rpc_timeout_ms).close_query(node.incarnation, query);
                        if (closed) break;
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    }
                    log << node.endpoint.str() << ' ' << node.incarnation << ' '
                        << (closed ? "closed" : "draining") << '\n';
                } catch (const std::exception &error) {
                    log << node.endpoint.str() << ' ' << node.incarnation << " unconfirmed "
                        << std::quoted(error.what()) << '\n';
                }
                if (scheduling.finish_query) scheduling.finish_query(node.descriptor(),query,closed);
            }
            {
                std::lock_guard<std::mutex> lock(terminal_mutex);
                final_executor.reset();
            }
            // Stop file serving and join in-flight handlers before deleting mirrors.
            depot.reset();
            for (const auto &name : {"mirror", "depot", "recovered", "spill", "result.tmp.parquet"}) {
                if (preserve_publication_staging && std::string(name) == "result.tmp.parquet") {
                    log << "local " << name << " retained for publication recovery\n"; continue;
                }
                std::error_code error;
                fs::remove_all(job / name, error);
                log << "local " << name << ' ' << (error ? "unconfirmed" : "removed")
                    << ' ' << std::quoted(error.message()) << '\n';
            }
        } catch (...) {
            // Files and log may be unavailable (e.g. disk failure); no success claim.
            std::cerr << "query cleanup could not finish: " << query << std::endl;
        }
    }

    fs::path finish_remote_table(const std::vector<Selected> &selected, const Schema &schema) {
        const auto directory = job / "table-output";
        check(fs::create_directory(directory), "table output directory exists");
        std::ostringstream index;
        index << "CSPARK_REMOTE_TABLE_OUTPUTS 1\nquery " << std::quoted(query) << "\nschema "
            << std::quoted(describe_schema(schema)) << "\ntasks " << selected.size() << '\n';
        std::vector<PublishedTableOutput> outputs;
        for (const auto &task : selected) {
            check_cancelled(); check(task.publication.has_value(), "missing selected publication");
            const auto &file = *task.publication;
            index << "task " << file.identity.stage_id << ' ' << file.identity.task_id << ' ' << file.identity.attempt_id
                << ' ' << std::quoted(file.target.catalog.str()) << ' ' << std::quoted(file.target.request_id)
                << ' ' << std::quoted(file.target.uri) << ' ' << file.rows << ' ' << file.bytes << ' '
                << std::quoted(file.sha256) << ' ' << std::quoted(file.worker.str()) << ' ' << std::quoted(file.incarnation) << '\n';
            outputs.push_back(file);
        }
        const auto staged = job / "remote-table-selected.tmp";
        { std::ofstream out(staged); out << index.str(); out.close(); check(bool(out), "cannot stage remote selection"); }
        const auto marker = directory / "selected-remote.txt";
        std::lock_guard<std::mutex> lock(terminal_mutex);
        check_cancelled();
        write_query_fence(job, query, QueryFence::Publishing);
        save_query_publication(job, query, "table-output/selected-remote.txt", staged);
        publish_local_file(staged, marker);
        published_outputs = std::move(outputs);
        terminal = true;
        return marker;
    }

    fs::path finish_table(const std::vector<Selected> &selected, const Schema &schema) {
        const auto directory = job / "table-output";
        check(fs::create_directory(directory), "table output directory exists");
        std::ostringstream index;
        index << "CSPARK_TABLE_OUTPUTS 2\nquery " << std::quoted(query) << "\nschema " << std::quoted(describe_schema(schema))
            << "\ntasks " << selected.size() << '\n';
        std::vector<ResultManifest> outputs;
        for (const auto &task : selected) {
            check_cancelled();
            auto manifest = task.local;
            check(manifest.operation == TaskOperation::WriteTable && manifest.outputs.size() == 1, "invalid selected table output");
            auto &file = manifest.outputs.front();
            const auto name = task_name(manifest.identity);
            const auto destination = directory / (name + ".parquet");
            const auto receipt = publish_local_file(file.path, destination);
            check(receipt.bytes == file.bytes, "table output size changed");
            file.path = destination;
            const auto fingerprint = fingerprint_local_file(destination);
            const auto staging = job / (name + ".manifest.tmp");
            write_result_manifest(staging, manifest);
            const auto manifest_path = directory / (name + ".manifest");
            publish_local_file(staging, manifest_path);
            const auto manifest_fingerprint = fingerprint_local_file(manifest_path);
            index << "task " << std::quoted(manifest_path.filename().string()) << ' ' << fingerprint.bytes << ' '
                << std::quoted(fingerprint.sha256) << ' ' << manifest_fingerprint.bytes << ' '
                << std::quoted(manifest_fingerprint.sha256) << '\n';
            outputs.push_back(std::move(manifest));
        }
        const auto staged_index = job / "table-selected.tmp";
        {
            std::ofstream out(staged_index, std::ios::binary);
            out << index.str(); out.close(); check(bool(out), "cannot stage table selection");
        }
        // A cancellation accepted before this point leaves no selection marker.
        // This marker publishes a handoff, not the destination table's snapshot.
        std::lock_guard<std::mutex> lock(terminal_mutex);
        check_cancelled();
        const auto marker = directory / "selected.txt";
        write_query_fence(job, query, QueryFence::Publishing);
        save_query_publication(job, query, "table-output/selected.txt", staged_index);
        publish_local_file(staged_index, marker);
        table_outputs = std::move(outputs);
        terminal = true;
        return marker;
    }

    fs::path finish(const std::vector<Selected> &reduced, const std::string &result_sql) {
        check_cancelled();
        auto executor = std::make_shared<DuckDBExecutor>((job / "spill").string());
        {
            std::lock_guard<std::mutex> lock(terminal_mutex);
            check_cancelled();
            final_executor = executor;
        }
        std::string scan = "read_parquet([";
        bool first = true;
        for (const auto &result : reduced) for (const auto &file : result.local.outputs) {
            if (!first) scan += ',';
            first = false; scan += sql_string(file.path.string());
        }
        scan += "])";
        const auto temporary = job / "result.tmp.parquet";
        executor->query("CREATE TEMP VIEW input AS SELECT * FROM " + scan);
        executor->query("COPY (" + result_sql + ") TO " + sql_string(temporary.string()) + " (FORMAT PARQUET)");
        const auto result = job / "result.parquet";
        // Cancel acceptance and publication share one linearization point.
        std::lock_guard<std::mutex> lock(terminal_mutex);
        check_cancelled();
        write_query_fence(job, query, QueryFence::Publishing);
        save_query_publication(job, query, "result.parquet", temporary);
        publish_local_file(temporary, result);
        terminal = true;
        return result;
    }
};

NetworkCoordinator::NetworkCoordinator(fs::path job, std::vector<Endpoint> workers, NetworkOptions options, SchedulingHooks scheduling)
    : impl_(std::make_unique<Impl>(std::move(job), std::move(workers), options, std::string{}, false, RestoreTablePublication{}, std::move(scheduling))) {}
NetworkCoordinator::NetworkCoordinator(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
NetworkCoordinator::~NetworkCoordinator() = default;
fs::path NetworkCoordinator::resume(const fs::path &job, const std::string &query, const std::vector<Endpoint> &workers) {
    check(!query.empty(), "resume query identity required");
    NetworkCoordinator coordinator(std::make_unique<Impl>(job, workers, NetworkOptions{}, query));
    const auto plan = coordinator.impl_->recovery->plan;
    return coordinator.execute(plan);
}
std::vector<ResultManifest> NetworkCoordinator::resume_table(const fs::path &job, const std::string &query,
                                                            const std::vector<Endpoint> &workers) {
    check(!query.empty(), "resume query identity required");
    NetworkCoordinator coordinator(std::make_unique<Impl>(job, workers, NetworkOptions{}, query, true));
    const auto plan = coordinator.impl_->recovery->plan;
    return coordinator.execute_table(plan);
}
std::vector<PublishedTableOutput> NetworkCoordinator::resume_table_remote(const fs::path &job,
    const std::string &query, const std::vector<Endpoint> &workers, RestoreTablePublication restore) {
    check(!query.empty() && bool(restore), "remote resume requires query and Catalog restoration");
    NetworkCoordinator coordinator(std::make_unique<Impl>(job, workers, NetworkOptions{}, query, false, std::move(restore)));
    const auto plan = coordinator.impl_->recovery->plan;
    coordinator.execute(plan);
    return coordinator.impl_->published_outputs;
}
fs::path NetworkCoordinator::aggregate(const std::vector<fs::path> &inputs, const std::string &sql, uint32_t partitions) {
    return execute(aggregate_plan(inputs, partitions, sql));
}
fs::path NetworkCoordinator::inner_join(const std::vector<fs::path> &left, const std::vector<fs::path> &right, uint32_t partitions) {
    return execute(inner_join_plan(left, right, partitions));
}
fs::path NetworkCoordinator::execute(const ExecutionPlan &plan) {
    const auto started = std::chrono::steady_clock::now();
    const auto cpu_before = Impl::process_cpu();
    try {
        const auto result = impl_->execute(plan);
        const auto cleanup_started = std::chrono::steady_clock::now();
        impl_->cleanup();
        const auto cleanup_ns = Impl::elapsed(cleanup_started);
        const auto cpu_after = Impl::process_cpu();
        impl_->save_timings(cleanup_ns, Impl::elapsed(started), cpu_before, cpu_after);
        return result;
    }
    catch (...) {
        std::error_code statistics_error;
        fs::remove(impl_->job / "stage-statistics.txt", statistics_error);
        fs::remove(impl_->job / "stage-statistics.tmp", statistics_error);
        {
            std::lock_guard<std::mutex> lock(impl_->terminal_mutex);
            impl_->terminal = true;
            impl_->preserve_publication_staging = true;
            try {
                if (read_query_fence(impl_->job, impl_->query) == QueryFence::None)
                    write_query_fence(impl_->job, impl_->query, QueryFence::Failed);
                impl_->preserve_publication_staging = read_query_fence(impl_->job, impl_->query) == QueryFence::Publishing;
            } catch (const std::exception &error) {
                std::cerr << "query terminal intent unresolved: " << error.what() << '\n';
            }
        }
        std::error_code ignored;
        if (!impl_->preserve_publication_staging) fs::remove(impl_->job / "result.tmp.parquet", ignored);
        for (size_t i = 0; i < impl_->history.size(); ++i) {
            if (impl_->history[i].state == "running" || impl_->history[i].state == "pending" ||
                impl_->history[i].state == "waiting_capacity")
                impl_->record(i, impl_->cancelled.load() ? "cancelled" : "abandoned",
                              "query aborted; late results will not be selected");
        }
        impl_->cleanup();
        if (impl_->cancelled.load()) throw Cancelled();
        throw;
    }
}
std::vector<ResultManifest> NetworkCoordinator::execute_table(const ExecutionPlan &plan) {
    impl_->table_mode = true;
    execute(plan);
    return impl_->table_outputs;
}
std::vector<PublishedTableOutput> NetworkCoordinator::execute_table_remote(const ExecutionPlan &plan,
    PrepareTablePublication prepare, ConfirmTablePublication confirm) {
    check(bool(prepare) && bool(confirm), "remote publication callbacks required");
    impl_->table_mode = true;
    impl_->prepare_publication = std::move(prepare);
    impl_->confirm_publication = std::move(confirm);
    execute(plan);
    return impl_->published_outputs;
}
std::vector<PublishedTableOutput> read_remote_table_outputs(
    const fs::path &directory, const Schema &expected_schema,
    const std::string &expected_query, const Endpoint &expected_catalog,
    const std::string &expected_request, ConfirmTablePublication confirm) {
    validate_schema(expected_schema);
    check(!expected_query.empty() && !expected_request.empty() && bool(confirm), "restore context required");
    const auto path = directory / "selected-remote.txt";
    const auto before = fingerprint_local_file(path);
    check(before.bytes > 0 && before.bytes <= 8388608, "remote selection metadata limit exceeded");
    std::ifstream file(path, std::ios::binary);
    std::string text(before.bytes, '\0');
    file.read(text.data(), static_cast<std::streamsize>(text.size()));
    check(file.gcount() == static_cast<std::streamsize>(text.size()) && file.peek() == EOF,
        "remote selection metadata changed");
    const auto after = fingerprint_local_file(path);
    check(after.bytes == before.bytes && after.sha256 == before.sha256, "remote selection metadata changed");
    std::istringstream input(text);
    const auto field = [&](const char *expected) {
        std::string actual; check(bool(input >> actual) && actual == expected, "invalid remote selection field");
    };
    const auto number = [&](uint64_t maximum) {
        std::string token; check(bool(input >> token), "missing remote selection integer");
        uint64_t value = 0;
        const auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
        check(parsed.ec == std::errc{} && parsed.ptr == token.data() + token.size() && value <= maximum,
            "invalid remote selection integer");
        return value;
    };
    const auto quoted = [&]() {
        input >> std::ws; check(input.peek() == '"', "expected quoted remote selection value");
        std::string value;
        check(bool(input >> std::quoted(value)) && value.find('\0') == std::string::npos,
            "invalid remote selection string");
        return value;
    };
    field("CSPARK_REMOTE_TABLE_OUTPUTS"); check(number(1) == 1, "unsupported remote selection version");
    field("query"); check(quoted() == expected_query, "remote selection query mismatch");
    field("schema"); check(quoted() == describe_schema(expected_schema), "remote selection schema mismatch");
    field("tasks"); const auto count = number(10000); check(count > 0, "empty remote selection");
    std::set<uint32_t> tasks;
    std::set<std::string> uris;
    std::vector<PublishedTableOutput> outputs;
    for (uint64_t i = 0; i < count; ++i) {
        field("task"); PublishedTableOutput output;
        output.identity = {expected_query, static_cast<uint32_t>(number(UINT32_MAX)),
            static_cast<uint32_t>(number(UINT32_MAX)), static_cast<uint32_t>(number(UINT32_MAX))};
        output.target.catalog = Endpoint::parse(quoted());
        output.target.request_id = quoted(); output.target.uri = quoted();
        validate_s3_uri(output.target.uri);
        check(output.target.catalog.str() == expected_catalog.str() && output.target.request_id == expected_request,
            "remote selection write context mismatch");
        output.rows = number(INT64_MAX); output.bytes = number(INT64_MAX); output.sha256 = quoted();
        check(output.bytes > 0 && output.sha256.size() == 64 &&
            output.sha256.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid remote selection fingerprint");
        output.worker = Endpoint::parse(quoted()); output.incarnation = quoted();
        check(!output.incarnation.empty(), "missing remote selection Worker incarnation");
        check(tasks.insert(output.identity.task_id).second && uris.insert(output.target.uri).second &&
            (outputs.empty() || outputs.front().identity.stage_id == output.identity.stage_id),
            "duplicate or inconsistent remote selection task");
        outputs.push_back(std::move(output));
    }
    input >> std::ws; check(input.eof(), "trailing remote selection data");
    // Parse the entire document before invoking trusted Catalog callbacks.
    for (const auto &output : outputs) {
        OutputFile receipt; receipt.rows = output.rows; receipt.bytes = output.bytes;
        check(confirm(output.target, receipt) == output.sha256, "remote selection Catalog receipt mismatch");
    }
    return outputs;
}
bool NetworkCoordinator::request_cancel() { return impl_->request_cancel(); }
const std::string &NetworkCoordinator::query_id() const { return impl_->query; }
const std::vector<RemoteAttempt> &NetworkCoordinator::attempts() const { return impl_->history; }
} // namespace cspark
