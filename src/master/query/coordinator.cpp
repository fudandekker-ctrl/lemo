#include "cspark/master/dag_scheduler.hpp"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/stage_execution.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/optimizer_feedback.hpp"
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
using Selected = SelectedTaskOutput;
}

struct NetworkCoordinator::Impl {
    SchedulingHooks scheduling;
    std::shared_ptr<TaskSchedulerQuery> task_scheduler;
    std::shared_ptr<TaskSchedulerImpl> scheduler_owner;
    std::mutex timing_log_mutex;
    std::unique_ptr<StageExecutionState> stage_executions;
    std::unique_ptr<StageOutputTracker> outputs;
    fs::path job;
    std::string query = query_token();
    NetworkOptions options;
    std::shared_ptr<const OptimizerFeedbackPlan> optimizer_feedback;
    std::unique_ptr<QueryDirectoryLease> directory_lease;
    std::optional<CoordinatorCheckpoint> recovery;
    std::unique_ptr<NetworkServer> depot;
    std::ofstream events;
    bool used = false;
    std::atomic<bool> cancelled{false};
    std::mutex terminal_mutex;
    bool terminal = false, table_handoff_published = false;
    bool preserve_publication_staging = false;
    bool table_mode = false, partitioned_result = false;
    std::function<void(uint64_t)> admit_result_bytes;
    // Populated only after this execution publishes its validated local files.
    // Recovery continues to derive its authority from the durable marker.
    std::vector<fs::path> partitioned_files;
    bool remote_result = false;
    std::vector<RemoteResultFile> remote_result_files;
    std::mutex capability_mutex;
    std::map<std::pair<std::string,std::string>,uint32_t> result_capabilities;
    std::vector<ResultManifest> table_outputs;
    NativeWriteCallbacks native_write;
    PrepareTablePublication prepare_publication;
    ConfirmTablePublication confirm_publication;
    uint32_t publication_stage = 0;
    std::set<std::string> publication_uris;
    std::vector<PublishedTableOutput> published_outputs;
    std::shared_ptr<DuckDBExecutor> final_executor;
    WallIntervals intervals;
    uint64_t setup_ns = 0, stages_ns = 0, final_fetch_ns = 0, finish_ns = 0, statistics_ns = 0;
    uint64_t control_begin_ns = 0, control_end_ns = 0;
    AqeTelemetry aqe_telemetry;
    AdaptiveDiagnostics adaptive_diagnostics{AdaptiveDiagnostics::configured()};
    uint64_t activated_revision = 0;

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

    void save_aqe_telemetry() noexcept {
        if(adaptive_diagnostics.enabled())try {
            auto directory=job;
            if(const auto *sink=std::getenv("CSPARK_AQE_DIAGNOSTICS_DIR"))if(*sink){directory=fs::path(sink)/job.filename();fs::create_directories(directory);}
            std::ofstream out(directory/(recovery?"aqe-diagnostics.resume.json":"aqe-diagnostics.json"));adaptive_diagnostics.write(out);out.close();
            if(!out)throw std::runtime_error("cannot export AQE diagnostics");
        }catch(...){std::cerr<<"AQE diagnostics export unavailable\n";}
        if (aqe_telemetry.enabled()) {
            try {
                auto directory = job;
                // An explicit diagnostic sink survives QueryService result release.
                // No data/checkpoint ownership is transferred to that directory.
                const auto sink = std::getenv("CSPARK_AQE_TELEMETRY_DIR");
                if (sink && *sink) {
                    directory = fs::path(sink) / job.filename();
                    fs::create_directories(directory);
                }
                std::ofstream trace(directory / "aqe-trace.json");
                aqe_telemetry.write_trace(trace); trace.close();
                std::ofstream metrics(directory / "aqe-metrics.prom");
                aqe_telemetry.write_metrics(metrics); metrics.close();
                if (!trace || !metrics) throw std::runtime_error("cannot export AQE telemetry");
            } catch (...) { std::cerr << "AQE telemetry export unavailable\n"; }
        }
    }

    void save_timings(uint64_t cleanup_ns, uint64_t total_ns, ProcessCpu before, ProcessCpu after) noexcept {
        save_aqe_telemetry();
        // Diagnostics must never change the outcome of an already published query.
        try {
            const bool available = before.available && after.available &&
                after.user_ns >= before.user_ns && after.system_ns >= before.system_ns;
            std::ofstream out(job / "coordinator-timings.json");
            out << "{\"version\":2,\"aqe_enabled\":" << (options.aqe_enabled ? "true" : "false")
                << ",\"setup_ns\":" << setup_ns
                << ",\"stages_ns\":" << stages_ns << ",\"final_fetch_ns\":" << final_fetch_ns
                << ",\"finish_ns\":" << finish_ns << ",\"cleanup_ns\":" << cleanup_ns
                << ",\"statistics_ns\":" << statistics_ns
                << ",\"total_ns\":" << total_ns
                << ",\"process_cpu_available\":" << (available ? "true" : "false")
                << ",\"process_user_ns\":" << (available ? after.user_ns - before.user_ns : 0)
                << ",\"process_system_ns\":" << (available ? after.system_ns - before.system_ns : 0) << ",\"control\":";
            task_scheduler->control_timings()->write_json(out, control_begin_ns, control_end_ns);
            out << "}\n";
            out.close();
            if (!out) throw std::runtime_error("cannot save Coordinator timings");
            if (intervals.enabled()) {
                std::ofstream wall(job / "coordinator-intervals.json");intervals.write_json(wall);
                std::ofstream control(job / "control-intervals.json");
                task_scheduler->control_timings()->write_intervals(control,control_begin_ns,control_end_ns);
            }
        } catch (const std::exception &error) {
            std::cerr << "Coordinator timings unavailable: " << error.what() << '\n';
        }
    }

    void check_cancelled() const {
        if (cancelled.load()) throw Cancelled();
    }

    bool request_cancel(bool before_table_commit = false) {
        std::lock_guard<std::mutex> lock(terminal_mutex);
        if (cancelled.load()) return true;
        if (terminal) return before_table_commit && table_handoff_published;
        write_query_fence(job, query, QueryFence::Cancelled);
        cancelled.store(true);
        if (final_executor) final_executor->request_stop();
        return true;
    }

    Impl(fs::path directory, std::vector<Endpoint> workers, NetworkOptions settings, const std::string &resume_query = {}, bool resume_local_table = false, RestoreTablePublication restore_publication = {}, SchedulingHooks hooks = {}, std::shared_ptr<TaskSchedulerImpl> scheduler = {})
        : scheduling(std::move(hooks)), scheduler_owner(std::move(scheduler)), job(fs::absolute(directory).lexically_normal()), options(settings) {
        std::vector<RemoteAttempt> restored_history;
        check(!scheduling.discover || (scheduling.reserve && scheduling.release && scheduling.valid && scheduling.accept && scheduling.finish_query), "incomplete scheduling hooks");
        if (!resume_query.empty()) {
            recovery = load_coordinator_checkpoint(job, resume_query);
            check(recovery->context.has_value(), "resume requires saved execution context");
            check(recovery->fence == QueryFence::None, "query is terminal; reconcile publication instead of resuming tasks");
            const auto expected_mode = restore_publication ? QueryExecutionMode::RemoteTable :
                (resume_local_table ? QueryExecutionMode::LocalTable : QueryExecutionMode::Query);
            partitioned_result = !resume_local_table && !restore_publication &&
                (recovery->context->mode == QueryExecutionMode::PartitionedQuery ||
                 recovery->context->mode == QueryExecutionMode::RemotePartitionedQuery);
            remote_result = partitioned_result && recovery->context->mode == QueryExecutionMode::RemotePartitionedQuery;
            check(recovery->context->mode == expected_mode || partitioned_result, "resume mode differs from saved execution mode; remote writes require Catalog recovery");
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
            fs::remove(job / "optimizer-feedback.txt");
            fs::remove(job / "stage-statistics.tmp");
            fs::remove(job / "optimizer-feedback.tmp");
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
            query = resume_query; options = recovery->context->options;
            for (const auto &saved : recovery->attempts) {
                restored_history.push_back({saved.identity, saved.worker,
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
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [this] { check_cancelled(); };
        callbacks.submit_fenced = [this](const std::function<void()> &submit) {
            std::lock_guard<std::mutex> lock(terminal_mutex);
            check_cancelled();
            submit();
        };
        callbacks.select_fenced = [this](const std::function<void()> &select) {
            std::unique_lock<std::mutex> lock(terminal_mutex, std::try_to_lock);
            if (!lock) return false;
            check_cancelled();
            select();
            return true;
        };
        callbacks.prepare_attempt = [this](RemoteTask &request) {
            if (native_write.prepare && is_table_output(request.spec))
                request.native_write = native_write.prepare(request.spec.identity);
            if (prepare_publication && request.spec.identity.stage_id == publication_stage) {
                request.publication = prepare_publication(request.spec.identity);
                check(publication_uris.insert(request.publication->uri).second,
                    "publication target reused across attempts");
            }
        };
        callbacks.validate_worker = [this](const RemoteTask &,const SchedulingWorker &worker) {
            if(!remote_result)return;
            check_cancelled();
            const auto identity=std::make_pair(worker.endpoint.str(),worker.incarnation);
            uint32_t protocol=0;bool cached=false;
            {
                std::lock_guard<std::mutex> lock(capability_mutex);
                const auto found=result_capabilities.find(identity);
                if(found!=result_capabilities.end()) {protocol=found->second;cached=true;}
            }
            if(!cached) {
                protocol=NetworkClient(worker.endpoint,options.rpc_timeout_ms).inventory(worker.incarnation).result_lease_protocol;
                std::lock_guard<std::mutex> lock(capability_mutex);
                if(result_capabilities.size()<256)result_capabilities.emplace(identity,protocol);
            }
            check_cancelled();
            if(protocol!=1)throw WorkerCapabilityError("Worker does not support result lease protocol 1; upgrade matching Worker before cursor execution");
        };
        callbacks.prepare_result = [this](const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result) {
            auto selected = std::make_shared<Selected>(select_output(request, worker, result));
            PreparedTaskResult prepared;
            if (selected->publication) prepared.publication_sha256 = selected->publication->sha256;
            if (selected->publication) prepared.output_sha256.push_back(selected->publication->sha256);
            else prepared.output_sha256 = NetworkClient(worker.endpoint, std::max(3000, options.rpc_timeout_ms))
                .output_hashes(worker.incarnation, result);
            selected->sha256 = prepared.output_sha256;
            prepared.selected = [this, selected] {
                outputs->selected(std::move(*selected));
            };
            return prepared;
        };
        callbacks.event = [this](const RemoteAttempt &attempt) { record(attempt); };
        callbacks.timing = [this](const RemoteAttempt &attempt,const SchedulingWorker &worker) {
            collect_attempt_timing(attempt,worker);
        };
        callbacks.profile = [this](const TaskIdentity &identity, const SchedulingWorker &worker) {
            collect_profile(identity, worker.endpoint, worker.incarnation);
        };
        task_scheduler = scheduler_owner ? scheduler_owner->create_query(query, job / "tasks", options, scheduling, std::move(callbacks)) :
            std::make_shared<TaskSchedulerQuery>(query, job / "tasks", options, scheduling, std::move(callbacks));
        try {
            if (recovery) task_scheduler->restore(recovery->next_attempt, std::move(restored_history));
            task_scheduler->initialize(workers, recovery.has_value());
            if (recovery) check(depot->endpoint().str() == recovery->context->depot.str(), "original depot address not restored");
        } catch (...) {
            // A shared control turn may already hold this context. Fence it
            // before constructor unwinding destroys the callback owner.
            task_scheduler->detach();
            throw;
        }
    }
    ~Impl() {
        // Also covers callers that prepared a Coordinator but never executed it.
        // Stop callbacks before member destruction, regardless of shared owners.
        if (task_scheduler) task_scheduler->detach();
    }

    struct AttemptClock {
        std::optional<std::chrono::steady_clock::time_point> started;
        uint64_t started_ms=0, finished_ms=0, duration_ns=0;
    };
    std::map<std::pair<std::string,uint64_t>,AttemptClock> attempt_clocks;
    void record(const RemoteAttempt &attempt) {
        const auto &state = attempt.state;
        const auto &detail = attempt.detail;
        auto &clock=attempt_clocks[{task_name(attempt.identity),attempt.stage_round}];
        const auto wall_ms=[] {return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());};
        if(state=="running" && !clock.started) {clock.started=std::chrono::steady_clock::now();clock.started_ms=wall_ms();}
        if(clock.started && !clock.finished_ms && (state=="selected" || state=="failed" || state=="lost" ||
            state=="fetch_failed" || state=="cancelled" || state=="abandoned")) {
            clock.duration_ns=elapsed(*clock.started);clock.finished_ms=wall_ms();
        }
        events << std::quoted(query) << ' ' << task_name(attempt.identity) << ' ' << attempt.worker.str()
               << ' ' << state << ' ' << std::quoted(detail) << " round=" << attempt.stage_round;
        if(clock.started)events << " started_ms=" << clock.started_ms;
        if(clock.finished_ms)events << " finished_ms=" << clock.finished_ms << " duration_ns=" << clock.duration_ns;
        events << std::endl;
        check(bool(events), "cannot write event log");
        std::cout << "network " << task_name(attempt.identity) << " worker=" << attempt.worker.str()
                  << " state=" << state << (detail.empty() ? "" : " detail=" + detail) << std::endl;
    }

    void collect_attempt_timing(const RemoteAttempt &attempt,const SchedulingWorker &worker) noexcept {
        try {
            for(int retry=0;retry<3;++retry) {
                const auto data=NetworkClient(worker.endpoint,options.rpc_timeout_ms).attempt_timings(worker.incarnation,attempt.identity);
                std::istringstream in(data);std::string magic;unsigned version=0;bool ready=false;
                check(bool(in>>magic>>version>>ready) && magic=="CSPARK_ATTEMPT_TIMINGS" && version==1,"invalid attempt timings");
                if(ready) {
                    std::lock_guard<std::mutex> guard(timing_log_mutex);
                    std::ofstream out(job/"task-timings.log",std::ios::app);
                    out << std::quoted(task_name(attempt.identity)) << ' ' << attempt.stage_round << ' ' << data << '\n';
                    check(bool(out),"cannot save attempt timings");return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        } catch(const std::exception &error) {
            std::cerr << "attempt timing unavailable " << task_name(attempt.identity) << ": " << error.what() << '\n';
        }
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

    Selected select_output(const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result) {
        check_cancelled();
        const auto &spec = request.spec;
        check(result.identity == spec.identity && result.operation == spec.operation, "result identity/operation mismatch");
        validate_result_layout(spec, result);
        if (!request.native_write.empty()) {
            check(bool(native_write.confirm), "native confirmation unavailable");
            native_write.confirm(spec.identity, request.native_write, result);
        }
        for (const auto &file : result.outputs) {
            check(file.path.parent_path() == "/objects" && file.path.filename().string() ==
                  remote_task_key(spec.identity) + output_suffix(spec.operation, file.port, file.partition), "unexpected artifact key");
        }
        if (request.publication) {
            check(result.outputs.size() == 1 && bool(confirm_publication), "invalid publication result");
            const auto &file = result.outputs.front();
            const auto digest = confirm_publication(*request.publication, file);
            check(digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos,
                "invalid confirmed publication digest");
            Selected selected{result, {}, PublishedTableOutput{spec.identity, *request.publication, file.rows, file.bytes, digest, worker.endpoint, worker.incarnation}, worker, {}};
            return selected;
        }
        Selected selected{result, {}, {}, worker, {}};
        for (const auto &file : result.outputs) {
            selected.sources.push_back({worker.endpoint, file.path.filename().string(), file.bytes,
                {}, "", InputOrigin::ExchangeOutput});
        }
        return selected;
    }

    fs::path execute(const ExecutionPlan &original_plan) {
        auto plan = original_plan;
        auto phase_start = std::chrono::steady_clock::now();
        check_cancelled();
        check(!used, "coordinator instances run one query only");
        validate_output_action(plan, table_mode);
        stage_executions = std::make_unique<StageExecutionState>(plan, query, job);
        if (partitioned_result) {
            check(plan.result_sql == "SELECT * FROM input", "partitioned result requires identity final projection");
            for (const auto &stage : plan.stages)
                check(!is_table_output(stage), "partitioned query cannot publish table writes");
            if (recovery) {
                check(!fs::exists(job / "result-files.txt"), "result marker exists without publication fence");
                check(!fs::exists(job / "result-remote.txt"), "remote result marker exists without publication fence");
                // A crash between adoption link/unlink can leave final-input
                // aliased to an abandoned payload. Obtain fresh private files.
                for (const auto &name : {"result-data", "result-files.tmp", "final-input"}) {
                    if (fs::exists(job / name)) fs::rename(job / name, job / (std::string(name) + "-abandoned-" + query_token()));
                }
            }
        }
        if (table_mode) {
            const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == plan.result_stage; });
            check(sink != plan.stages.end() && is_table_output(*sink) && plan.result_sql == "SELECT * FROM input",
                "table handoff requires WriteTable result stage and identity final projection");
        }
        if (prepare_publication) {
            publication_stage = plan.result_stage;
            for (const auto &stage : plan.stages) for (const auto &task : stage.tasks)
                for (const auto &input : task.inputs)
                    check(!input.producer || input.producer->stage_id != publication_stage,
                        "published result stage cannot feed another stage");
        }
        intervals.record("setup_validation",phase_start);
        auto detail_started=std::chrono::steady_clock::now();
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
        intervals.record("setup_sources",detail_started);detail_started=std::chrono::steady_clock::now();
        used = true;
        if (!recovery) {
            save_plan(job / "execution.plan", plan, query);
            save_execution_context(job, query, plan, options,
                prepare_publication ? QueryExecutionMode::RemoteTable : (table_mode ? QueryExecutionMode::LocalTable :
                    (remote_result ? QueryExecutionMode::RemotePartitionedQuery :
                        (partitioned_result ? QueryExecutionMode::PartitionedQuery : QueryExecutionMode::Query))),
                depot->endpoint());
            { std::ofstream out(job / "plan.txt"); out << describe_plan(plan); check(bool(out), "cannot save execution plan"); }
        } else check(encode_plan(plan, query) == encode_plan(recovery->plan, query), "resume plan differs from original");
        intervals.record("setup_records",detail_started);detail_started=std::chrono::steady_clock::now();
        for (const auto &entry : external) depot->publish(entry.second.key, entry.first);
        intervals.record("setup_publish",detail_started);
        setup_ns = elapsed(phase_start);
        intervals.record("setup", phase_start);
        phase_start = std::chrono::steady_clock::now();
        control_begin_ns = task_scheduler->control_timings()->now();
        outputs = std::make_unique<StageOutputTracker>(plan, query,
            fingerprint_local_file(job / "execution.plan").sha256, job);
        auto find_stage = [&](uint32_t id) -> const PlanStage & {
            const auto found = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &item) { return item.id == id; });
            check(found != plan.stages.end(), "lineage stage missing"); return *found;
        };
        auto make_request = [&](const PlanStage &planned, const PlanTask &task) {
            auto task_build_timer = task_scheduler->control_timings()->measure(ControlTimings::TaskBuild);
            RemoteTask request;
            request.spec = plan_task_spec(plan, planned, task, {query, planned.id, task.id, 0}, "/network/output");
            request.spec.inputs.clear();
            for (const auto &input : task.inputs) {
                if (!input.uri.empty() || input.empty) {
                    request.spec.inputs.push_back({{}, 0, input.uri, input.empty});
                    request.spec.inputs.back().range = input.range;
                    request.files.push_back({}); continue;
                }
                RemoteFile file;
                if (!input.producer) file = external.at(input.file);
                else {
                    std::string sha256;
                    file = outputs->input(*input.producer, &sha256);
                    const auto index = static_cast<uint32_t>(request.files.size());
                    for (const auto &port : task.input_ports) if ((port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::SkewBuild ||
                        port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight) &&
                        std::find(port.inputs.begin(), port.inputs.end(), index) != port.inputs.end())
                        request.broadcast_inputs.emplace(index, sha256);
                }
                request.spec.inputs.push_back({fs::path("/network") /
                    ("input-" + std::to_string(request.files.size()) + ".parquet"), file.bytes});
                request.spec.inputs.back().range = input.range;
                request.files.push_back(std::move(file));
            }
            return request;
        };
        DAGScheduler dag(plan, *outputs, *stage_executions);
        DAGScheduler::Callbacks dag_callbacks;
        std::set<uint32_t> checked_stages;
        // Historical proof copies only. Tracker remains the sole authority for
        // dispatch/reuse; recovery obtains these facts from durable receipts.
        std::map<std::string, AttemptCheckpoint> adaptive_proofs;
        uint64_t adaptive_proof_bytes = 0;
        std::optional<AdaptivePlanWriter> adaptive_writer;
        dag_callbacks.prepare = [&](uint32_t id) {
            adaptive_diagnostics.context(id,0);
            if(!options.aqe_enabled){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled);return;}
            if(recovery){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::RecoveryBypass);return;}
            if(table_mode){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::TableBypass);return;}
            if(!checked_stages.insert(id).second){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::AlreadyChecked);return;}
            adaptive_diagnostics.context(id,activated_revision+1);
            AdaptiveDiagnostics::Scope preparation(&adaptive_diagnostics,AdaptivePhase::Preparation);
            auto decision_timer = task_scheduler->control_timings()->measure(ControlTimings::AqeDecision);
            const auto &sink = find_stage(id);
            if (sink.operation != TaskOperation::LocalPlan || sink.tasks.empty() || sink.tasks[0].inputs.empty() ||
                !sink.tasks[0].inputs[0].producer) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::UnsupportedShape);return;}
            const Materialization *materialized = nullptr, *secondary = nullptr;
            if (sink.local_plan->inputs.size() == 2) {
                const auto join = std::find_if(sink.local_plan->nodes.begin(), sink.local_plan->nodes.end(),
                    [](const auto &node) { return node.kind == LocalNodeKind::InnerJoin; });
                if (join == sink.local_plan->nodes.end()) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::UnsupportedShape);return;}
                for (uint32_t side = 0; side < 2; ++side) {
                    auto child = join->children[side];
                    uint32_t port = 0;
                    while (true) {
                        const auto node = std::find_if(sink.local_plan->nodes.begin(), sink.local_plan->nodes.end(),
                            [&](const auto &n) { return n.id == child; });
                        if (node->kind == LocalNodeKind::Input) { port = node->input_port; break; }
                        if (node->kind != LocalNodeKind::Filter) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::UnsupportedShape);return;}
                        child = node->children.front();
                    }
                    const auto read = std::find_if(sink.tasks[0].input_ports.begin(), sink.tasks[0].input_ports.end(),
                        [&](const auto &p) { return p.port == port; });
                    if (read == sink.tasks[0].input_ports.end() || read->kind != PartitionReadKind::Shuffle) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::UnsupportedShape);return;}
                    const auto ref = *sink.tasks[0].inputs[read->inputs[0]].producer;
                    const auto *value = outputs->materialization(ref.stage_id);
                    if (side == 0) materialized = value; else secondary = value;
                }
            } else materialized = outputs->materialization(sink.tasks[0].inputs[0].producer->stage_id);
            if (!materialized || (sink.local_plan->inputs.size() == 2 && !secondary)) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::MissingMaterialization);return;}
            for(const auto *source:{materialized,secondary})if(source)
                adaptive_diagnostics.record(AdaptivePhase::InputSnapshot,AdaptiveOutcome::Observed,AdaptiveRule::None,source->statistics.stage_id,source->generation,source->blocks.size());
            AdaptiveDecisionDiagnostic choice;
            auto decision = select_adaptive_plan(plan, id, *materialized, secondary, options.aqe_rules,&choice);
            const AdaptiveOutcome outcomes[]={AdaptiveOutcome::Disabled,AdaptiveOutcome::NoCandidate,AdaptiveOutcome::SparseRejected,AdaptiveOutcome::Selected,AdaptiveOutcome::NotReached,AdaptiveOutcome::NotApplicable};
            for(size_t i=0;i<3;++i)adaptive_diagnostics.record(AdaptivePhase::Candidate,outcomes[size_t(choice.candidates[i])],AdaptiveRule(i+1));
            decision_timer.stop();
            if (!decision) return;
            auto record_timer = task_scheduler->control_timings()->measure(ControlTimings::AqeRecord);
            aqe_telemetry.context(id, activated_revision + 1);
            AqeTelemetry::Scope record_trace(&aqe_telemetry, AqeTelemetry::Record);
            AqeTelemetry::Scope proof_timer(&aqe_telemetry, AqeTelemetry::RecordProofs);
            check_cancelled();
            AdaptiveDiagnostics::Scope proof_scope(&adaptive_diagnostics,AdaptivePhase::ProofValidation);
            // The scheduler state lock fences selection/invalidation throughout
            // preparation. Publish the revision before any revised task exists.
            for (const auto *source : {materialized, secondary}) if (source) {
                std::map<uint32_t, ResultManifest> manifests;
                for (const auto &block : source->blocks) {
                    auto item = manifests.emplace(block.producer.task_id, ResultManifest{block.producer,find_stage(block.producer.stage_id).operation,{}});
                    item.first->second.outputs.push_back(block.output);
                }
                for (auto &item : manifests) {
                    const auto key = remote_task_key(item.second.identity);
                    const auto text = encode_result_manifest(item.second);
                    auto found = adaptive_proofs.find(key);
                    if (found != adaptive_proofs.end()) check(encode_result_manifest(*found->second.selected) == text, "adaptive historical selection changed");
                    else {
                        if (adaptive_proofs.size() >= 100000 || text.size() > 64ULL*1024*1024-adaptive_proof_bytes) {adaptive_diagnostics.record(AdaptivePhase::ProofValidation,AdaptiveOutcome::BudgetRejected);return;}
                        adaptive_proof_bytes += text.size();
                        AttemptCheckpoint proof; proof.identity = item.second.identity; proof.selected = std::move(item.second); adaptive_proofs.emplace(key,std::move(proof));
                    }
                }
            }
            proof_timer.stop();proof_scope.complete();
            AqeTelemetry::Scope writer_init(&aqe_telemetry, AqeTelemetry::RecordWriterInit);
            if (!adaptive_writer) adaptive_writer.emplace(job, plan, query);
            writer_init.stop();
            if (!adaptive_writer->append(plan, *materialized, *decision, secondary, &aqe_telemetry,&adaptive_diagnostics)) return;
            record_trace.stop();
            record_timer.stop();
            auto activate_timer = task_scheduler->control_timings()->measure(ControlTimings::AqeActivate);
            aqe_telemetry.context(id, ++activated_revision);
            AqeTelemetry::Scope activation(&aqe_telemetry, AqeTelemetry::Activation);
            AdaptiveDiagnostics::Scope activation_scope(&adaptive_diagnostics,AdaptivePhase::Activation);
            const auto validated = adaptive_writer->validated_plan();
            AdaptiveDiagnostics::Scope output_scope(&adaptive_diagnostics,AdaptivePhase::OutputInstall);
            outputs->replace_unstarted_tasks(decision->plan, decision->revised_stages, &aqe_telemetry, &validated);
            output_scope.complete();
            AdaptiveDiagnostics::Scope stage_scope(&adaptive_diagnostics,AdaptivePhase::StageInstall);
            stage_executions->replace_unstarted_tasks(decision->plan, decision->revised_stages, &aqe_telemetry);
            stage_scope.complete();
            AqeTelemetry::Scope install(&aqe_telemetry, AqeTelemetry::CoordinatorInstall);
            AdaptiveDiagnostics::Scope coordinator_scope(&adaptive_diagnostics,AdaptivePhase::CoordinatorInstall);
            plan = decision->plan;coordinator_scope.complete();activation_scope.complete();preparation.complete();
        };
        dag_callbacks.make_task = make_request;
        dag_callbacks.invalidated = [&](const TaskIdentity &identity, const std::string &) {
            invalidate_attempt_selection(job / "tasks", identity);
        };
        dag_callbacks.worker_lost = [&](const SchedulingWorker &worker) {
            check_cancelled();
            std::set<uint32_t> affected;
            for (const auto &identity : outputs->on_worker(worker)) {
                if (dag.output_lost(identity, *task_scheduler, dag_callbacks, "Worker instance lost; output revoked"))
                    affected.insert(identity.stage_id);
            }
            return std::vector<uint32_t>(affected.begin(), affected.end());
        };
        dag_callbacks.restore = [&](uint32_t id) {
            check_cancelled();
            const auto &planned = find_stage(id);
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
                    outputs->restore(Selected{*candidate->selected, {}, PublishedTableOutput{candidate->identity, original,
                        file.rows, file.bytes, candidate->publication_sha256, candidate->worker, candidate->incarnation},
                        {candidate->worker, candidate->incarnation, candidate->request->registration, 0}, {candidate->publication_sha256}});
                    collect_profile(candidate->identity, candidate->worker, candidate->incarnation);
                    continue;
                }
                if (candidate) {
                    bool available = false;
                    try {
                        const SchedulingWorker owner{candidate->worker, candidate->incarnation,
                            candidate->request ? candidate->request->registration : "", 0};
                        available = (!scheduling.valid || scheduling.valid(owner)) &&
                            NetworkClient(candidate->worker, std::max(3000, options.rpc_timeout_ms))
                                .output_hashes(candidate->incarnation, *candidate->selected) == candidate->output_sha256;
                    } catch (const NetworkError &) {
                        // Lost Worker/output: retain lineage and resubmit this producer.
                    }
                    if (available) {
                        Selected selected{*candidate->selected, {}, {},
                            {candidate->worker, candidate->incarnation, candidate->request ? candidate->request->registration : "", 0},
                            candidate->output_sha256};
                        for (const auto &file : selected.local.outputs) {
                            selected.sources.push_back({candidate->worker, file.path.filename().string(), file.bytes,
                                {}, "", InputOrigin::ExchangeOutput});
                        }
                        outputs->restore(std::move(selected));
                        collect_profile(candidate->identity, candidate->worker, candidate->incarnation);
                        continue;
                    }
                    invalidate_attempt_selection(job / "tasks", candidate->identity);
                    task_scheduler->invalidate(candidate->identity, "saved result unavailable during resume");
                }
            }
        };
        dag.run(*task_scheduler, dag_callbacks);
        control_end_ns = task_scheduler->control_timings()->now();
        stages_ns = elapsed(phase_start);
        intervals.record("stages", phase_start);
        phase_start = std::chrono::steady_clock::now();
        std::vector<Selected> results;
        while (true) {
            results = outputs->completed(plan.result_stage);
            if (remote_result) {
                if (const auto missing=prepare_remote_results(results,plan.result_port)) {
                    discard_remote_results();
                    dag.output_lost(*missing,*task_scheduler,dag_callbacks,"final result retention unavailable; DAGScheduler resubmission");
                    dag.run(*task_scheduler,dag_callbacks);
                    continue;
                }
                break; // Retained selected payloads stay on their original Workers.
            }
            if (partitioned_result) {
                // Include stale attempts and interrupted downloads still owned by
                // this query. Recompute can change selected sizes, never erase a
                // prior allocation from accounting while its bytes remain live.
                std::map<fs::path, uint64_t> retained;
                const auto directory = job / "final-input";
                uint64_t bytes = 0, additional = 0;
                const auto add = [](uint64_t &sum, uint64_t value) {
                    check(value <= UINT64_MAX - sum, "result staging size overflow"); sum += value;
                };
                if (fs::exists(directory)) for (const auto &entry : fs::recursive_directory_iterator(directory)) {
                    const auto status = entry.symlink_status();
                    check(fs::is_directory(status) || fs::is_regular_file(status), "unexpected result staging entry");
                    if (!fs::is_regular_file(status)) continue;
                    const auto size = fs::file_size(entry.path());
                    retained.emplace(entry.path(), size); add(bytes, size);
                }
                for (const auto &selected : results) for (const auto &file : selected.local.outputs) {
                    if (file.port != plan.result_port) continue;
                    const auto path = directory / remote_task_key(selected.local.identity) /
                        output_file_name(selected.local.operation, file.port, file.partition);
                    const auto found = retained.find(path);
                    const auto existing = found == retained.end() ? 0 : found->second;
                    if (file.bytes > existing) add(additional, file.bytes - existing);
                }
                add(bytes, additional);
                check_cancelled();
                if (admit_result_bytes) admit_result_bytes(bytes);
                check_cancelled();
                check(fs::space(job).available >= additional, "insufficient result staging filesystem space");
            }
            std::optional<TaskIdentity> missing;
            for (auto &selected : results) {
                if (selected.publication) continue;
                check_cancelled();
                for (size_t i = 0; i < selected.local.outputs.size(); ++i) {
                    auto &file = selected.local.outputs[i];
                    if (!table_mode && !prepare_publication && file.port != plan.result_port) continue;
                    file.path = job / "final-input" / remote_task_key(selected.local.identity) /
                        output_file_name(selected.local.operation, file.port, file.partition);
                    if (fs::is_regular_file(file.path)) {
                        const auto fingerprint = fingerprint_local_file(file.path, [this] { check_cancelled(); });
                        if (fingerprint.bytes == file.bytes && fingerprint.sha256 == selected.sha256.at(i)) continue;
                        fs::remove(file.path);
                    }
                    const auto &source = selected.sources.at(i);
                    fs::create_directories(file.path.parent_path());
                    try {
                        NetworkClient(source.owner, std::max(3000, options.rpc_timeout_ms))
                            .download(source.key, file.bytes, file.path, [this] { check_cancelled(); });
                        if (fingerprint_local_file(file.path, [this] { check_cancelled(); }).sha256 != selected.sha256.at(i)) {
                            fs::remove(file.path);
                            missing = selected.local.identity;
                            break;
                        }
                    } catch (const NetworkError &) { missing = selected.local.identity; break; }
                }
                if (missing) break;
            }
            if (!missing) break;
            dag.output_lost(*missing, *task_scheduler, dag_callbacks, "final Worker output unavailable; DAGScheduler resubmission");
            dag.run(*task_scheduler, dag_callbacks);
        }
        final_fetch_ns = elapsed(phase_start);
        intervals.record("final_fetch", phase_start);
        phase_start = std::chrono::steady_clock::now();
        const auto &result_stage = find_stage(plan.result_stage);
        const auto output = prepare_publication ? finish_remote_table(results, table_output_schema(result_stage)) :
            (table_mode ? finish_table(results, table_output_schema(result_stage)) :
                (remote_result ? finish_remote_partitioned() :
                    (partitioned_result ? finish_partitioned(results, plan.result_port) : finish(results, plan.result_sql, plan.result_port,result_stage.local_plan && std::any_of(result_stage.local_plan->nodes.begin(),result_stage.local_plan->nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::PartitionSort;})))));
        finish_ns = elapsed(phase_start);
        intervals.record("finish", phase_start);
        // Publish diagnostics only after successful query publication, from the final
        // selection set (including lineage and final-fetch recomputations).
        const auto statistics_started = std::chrono::steady_clock::now();
        try {
            std::ostringstream diagnostic;
            diagnostic << "cspark_stage_statistics 1\nvalidity published_query_only\n";
            const auto digest = fingerprint_local_file(job / "execution.plan").sha256;
            std::map<uint32_t, std::vector<ResultManifest>> selected_statistics;
            for (const auto &planned : plan.stages) if (!is_table_output(planned)) {
                auto &manifests = selected_statistics[planned.id];
                for (const auto &item : outputs->completed(planned.id)) manifests.push_back(item.local);
            }
            const auto statistics = summarize_stages(plan, query, digest, selected_statistics);
            for (const auto &planned : plan.stages) {
                if (is_table_output(planned)) {
                    diagnostic << "stage " << planned.id << " unsupported write_table\n";
                    continue;
                }
                diagnostic << encode_stage_statistics(statistics.at(planned.id));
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
        try {
            const auto digest = fingerprint_local_file(job / "execution.plan").sha256;
            OptimizerFeedbackReport feedback{query, digest, "missing-compilation-evidence", {}, 0};
            if (optimizer_feedback) {
                std::map<uint32_t, std::vector<ResultManifest>> selected;
                for (const auto &stage : plan.stages) if (!is_table_output(stage))
                    for (const auto &output : outputs->completed(stage.id)) selected[stage.id].push_back(output.local);
                feedback = collect_optimizer_feedback(*optimizer_feedback, original_plan, plan, query, digest, selected);
            }
            const auto temporary = job / "optimizer-feedback.tmp";
            std::ofstream out(temporary);
            out << encode_optimizer_feedback(feedback); out.close();
            check(bool(out), "cannot save optimizer feedback");
            fs::rename(temporary, job / "optimizer-feedback.txt");
        } catch (const std::exception &error) {
            std::error_code ignored;
            fs::remove(job / "optimizer-feedback.tmp", ignored);
            fs::remove(job / "optimizer-feedback.txt", ignored);
            std::cerr << "Optimizer feedback unavailable: " << error.what() << '\n';
        }
        statistics_ns = elapsed(statistics_started);
        intervals.record("statistics",statistics_started);
        return output;
    }

    void cleanup() noexcept {
        // Resource cleanup cannot change an already published result or query error.
        auto detail_started=std::chrono::steady_clock::now();
        task_scheduler->detach();
        if (outputs) outputs->retire();
        intervals.record("cleanup_detach",detail_started);detail_started=std::chrono::steady_clock::now();
        try {
            std::ofstream log(job / "cleanup.log");
            // A prepared publication may already be durable; never revoke its
            // references on uncertain publication. Unpublished holds are garbage.
            if(remote_result && !preserve_publication_staging && !fs::exists(job/"result-remote.txt")) {
                std::set<std::pair<std::string,std::string>> released;
                for(const auto &file:remote_result_files) {
                    if(!released.emplace(file.owner.str(),file.incarnation).second)continue;
                    try {NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms)).release_results(file.incarnation,query);}
                    catch(const std::exception &error) {log << "remote result retained until expiry " << std::quoted(error.what()) << '\n';}
                }
            }
            const auto &workers = task_scheduler->workers();
            for (size_t index = 0; index < workers.size(); ++index) {
                const auto &node = workers[index];
                if (node.incarnation.empty()) continue;
                bool closed = false;
                try {
                    for (int retry = 0; retry < 3; ++retry) {
                        closed = task_scheduler->close_query(index);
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
            intervals.record("cleanup_workers",detail_started);detail_started=std::chrono::steady_clock::now();
            {
                std::lock_guard<std::mutex> lock(terminal_mutex);
                final_executor.reset();
            }
            // Stop file serving and join in-flight handlers before deleting mirrors.
            depot.reset();
            intervals.record("cleanup_depot",detail_started);detail_started=std::chrono::steady_clock::now();
            if (outputs) outputs->release();
            for (const auto &name : {"mirror", "depot", "recovered", "final-input", "spill", "result.tmp.parquet", "result-files.tmp", "result-remote.tmp"}) {
                if (preserve_publication_staging && (std::string(name) == "result.tmp.parquet" || std::string(name) == "result-files.tmp" || std::string(name) == "result-remote.tmp")) {
                    log << "local " << name << " retained for publication recovery\n"; continue;
                }
                std::error_code error;
                fs::remove_all(job / name, error);
                log << "local " << name << ' ' << (error ? "unconfirmed" : "removed")
                    << ' ' << std::quoted(error.message()) << '\n';
            }
            intervals.record("cleanup_files",detail_started);
            if (partitioned_result && !preserve_publication_staging && !fs::exists(job / "result-files.txt")) {
                std::error_code error;
                fs::remove_all(job / "result-data", error);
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
            check(is_table_output(manifest) && manifest.outputs.size() == 1, "invalid selected table output");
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
        table_handoff_published = true;
        terminal = true;
        return marker;
    }

    void discard_remote_results() {
        std::set<std::pair<std::string,std::string>> released;
        for(const auto &file:remote_result_files) {
            if(!released.emplace(file.owner.str(),file.incarnation).second)continue;
            try {NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms)).release_results(file.incarnation,query);}
            catch (...) { /* Unknown releases retain Worker quota until expiry. */ }
        }
        remote_result_files.clear();
    }
    std::optional<TaskIdentity> prepare_remote_results(const std::vector<Selected> &selected,uint32_t port) {
        check(remote_result_files.empty(),"remote result preparation was not retired");
        auto &files=remote_result_files;
        for(const auto &item:selected) for(size_t i=0;i<item.local.outputs.size();++i) {
            const auto &file=item.local.outputs[i];if(file.port!=port)continue;
            check(files.size()<10000,"remote result file limit");check_cancelled();
            const auto key=remote_task_key(item.local.identity)+"-result-"+std::to_string(i)+"-held";
            files.push_back({item.local.identity,static_cast<uint32_t>(i),item.worker.endpoint,item.worker.incarnation,
                key,file.bytes,item.sha256.at(i)});
            try {
                const auto held=NetworkClient(item.worker.endpoint,std::max(3000,options.rpc_timeout_ms))
                    .retain_result(item.worker.incarnation,item.local,static_cast<uint32_t>(i),item.sha256.at(i),3600000);
                check(held==key,"unexpected retained result key");
            } catch(const NetworkError &) {check_cancelled();return item.local.identity;}
        }
        check(!files.empty(),"empty remote result selection");
        for(const auto &file:files) {
            check_cancelled();
            try {NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms)).renew_result(file.incarnation,file.key,3600000);}
            catch(const NetworkError &) {check_cancelled();return file.identity;}
        }
        return {};
    }
    fs::path finish_remote_partitioned() {
        check_cancelled();check(!remote_result_files.empty(),"remote result preparation missing");
        std::ostringstream marker;
        marker << "CSPARK_REMOTE_RESULT 1\n" << std::quoted(query) << ' ' << remote_result_files.size() << '\n';
        for(const auto &file:remote_result_files) {
            marker << file.identity.stage_id << ' ' << file.identity.task_id << ' ' << file.identity.attempt_id << ' '
                << file.output << ' ' << std::quoted(file.owner.str()) << ' ' << std::quoted(file.incarnation) << ' '
                << std::quoted(file.key) << ' ' << file.bytes << ' ' << std::quoted(file.sha256) << '\n';
        }
        const auto text=marker.str();check(text.size()<=4*1024*1024,"remote result manifest exceeds limit");
        const auto staged=job/"result-remote.tmp";
        {std::ofstream out(staged);out<<text;out.close();check(bool(out),"cannot stage remote result");}
        std::lock_guard<std::mutex> lock(terminal_mutex);check_cancelled();
        write_query_fence(job,query,QueryFence::Publishing);
        save_query_publication(job,query,"result-remote.txt",staged);
        publish_local_file(staged,job/"result-remote.txt");
        terminal=true;
        return job/"result-remote.txt";
    }
    fs::path finish_partitioned(const std::vector<Selected> &selected, uint32_t port) {
        check_cancelled();
        check(fs::create_directory(job / "result-data"), "partitioned result directory already exists");
        size_t count = 0;
        for (const auto &item : selected) for (const auto &file : item.local.outputs) if (file.port == port) ++count;
        check(count > 0 && count <= 10000, "partitioned result file count outside limit");
        std::vector<fs::path> files;
        files.reserve(count);
        std::ostringstream marker;
        marker << "CSPARK_RESULT_FILES 1\n" << std::quoted(query) << ' ' << count << '\n';
        size_t index = 0;
        for (const auto &item : selected) for (size_t i = 0; i < item.local.outputs.size(); ++i) {
            const auto &file = item.local.outputs[i];
            if (file.port != port) continue;
            check_cancelled();
            const auto name = "result-data/" + std::to_string(index++) + ".parquet";
            adopt_local_file(file.path, job / name);
            const auto hash = fingerprint_local_file(job / name, [this] { check_cancelled(); });
            check(hash.bytes == file.bytes && hash.sha256 == item.sha256.at(i), "partitioned result payload changed");
            marker << std::quoted(name) << ' ' << hash.bytes << ' ' << std::quoted(hash.sha256) << '\n';
            files.push_back(job / name);
        }
        const auto staged = job / "result-files.tmp";
        { std::ofstream out(staged); out << marker.str(); out.close(); check(bool(out), "cannot stage partitioned result"); }
        std::lock_guard<std::mutex> lock(terminal_mutex);
        check_cancelled();
        write_query_fence(job, query, QueryFence::Publishing);
        save_query_publication(job, query, "result-files.txt", staged);
        publish_local_file(staged, job / "result-files.txt");
        partitioned_files = std::move(files);
        terminal = true;
        return job / "result-files.txt";
    }

    fs::path finish(const std::vector<Selected> &reduced, const std::string &result_sql, uint32_t port,bool ordered) {
        check_cancelled();
        std::vector<fs::path> files;
        for (const auto &result : reduced) for (const auto &file : result.local.outputs) {
            if (file.port == port) files.push_back(file.path);
        }
        const auto temporary = job / "result.tmp.parquet";
        if (result_sql == "SELECT * FROM input" && files.size() == 1) {
            // The selected payload is already a complete, validated result. Keep
            // the ordinary staged name so interrupted publication replays through
            // the same receipt path. Publication makes its own immutable copy.
            std::error_code error;
            fs::create_hard_link(files.front(), temporary, error);
            if (error) fs::copy_file(files.front(), temporary);
        } else {
            auto executor = std::make_shared<DuckDBExecutor>((job / "spill").string());
            {
                std::lock_guard<std::mutex> lock(terminal_mutex);
                check_cancelled();
                final_executor = executor;
            }
            if(ordered){
                // Range Tasks are already ordered; concatenate their files in
                // range order without parallel scan reordering or re-sorting.
                executor->query("SET threads=1");executor->query("SET preserve_insertion_order=true");
            }
            std::string scan = "read_parquet([";
            bool first = true;
            for (const auto &file : files) {
                if (!first) scan += ',';
                first = false; scan += sql_string(file.string());
            }
            scan += "])";
            executor->query("CREATE TEMP VIEW input AS SELECT * FROM " + scan);
            executor->query("COPY (" + result_sql + ") TO " + sql_string(temporary.string()) + " (FORMAT PARQUET)");
        }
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

NetworkCoordinator::NetworkCoordinator(fs::path job, std::vector<Endpoint> workers, NetworkOptions options, SchedulingHooks scheduling, std::shared_ptr<TaskSchedulerImpl> scheduler, std::shared_ptr<const OptimizerFeedbackPlan> feedback)
    : impl_(std::make_unique<Impl>(std::move(job), std::move(workers), options, std::string{}, false, RestoreTablePublication{}, std::move(scheduling), std::move(scheduler))) { impl_->optimizer_feedback = std::move(feedback); }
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
        impl_->intervals.record("cleanup",cleanup_started);
        const auto cpu_after = Impl::process_cpu();
        impl_->save_timings(cleanup_ns, Impl::elapsed(started), cpu_before, cpu_after);
        return result;
    }
    catch (...) {
        std::error_code statistics_error;
        fs::remove(impl_->job / "stage-statistics.txt", statistics_error);
        fs::remove(impl_->job / "optimizer-feedback.txt", statistics_error);
        fs::remove(impl_->job / "stage-statistics.tmp", statistics_error);
        fs::remove(impl_->job / "optimizer-feedback.tmp", statistics_error);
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
        impl_->save_aqe_telemetry();
        impl_->task_scheduler->abandon(impl_->cancelled.load());
        if (impl_->stage_executions) impl_->stage_executions->abort(impl_->cancelled.load());
        impl_->cleanup();
        if (impl_->cancelled.load()) throw Cancelled();
        throw;
    }
}
std::vector<fs::path> NetworkCoordinator::execute_partitioned(const ExecutionPlan &plan,
    std::function<void(uint64_t)> admit_bytes) {
    impl_->partitioned_result = true;
    impl_->admit_result_bytes = std::move(admit_bytes);
    execute(plan);
    // finish_partitioned already checks every adopted payload before committing
    // the marker. cleanup retains result-data. Rehashing here would reread the
    // entire result after publication and outside the cancellable preparation.
    check(!impl_->partitioned_files.empty(), "partitioned execution did not publish its files");
    return std::move(impl_->partitioned_files);
}
std::vector<RemoteResultFile> NetworkCoordinator::execute_remote_partitioned(const ExecutionPlan &plan) {
    impl_->partitioned_result=true;impl_->remote_result=true;
    execute(plan);
    check(!impl_->remote_result_files.empty(),"remote execution did not publish its files");
    return std::move(impl_->remote_result_files);
}
std::vector<ResultManifest> NetworkCoordinator::execute_table(const ExecutionPlan &plan, NativeWriteCallbacks native) {
    check(bool(native.prepare) == bool(native.confirm), "incomplete native write callbacks");
    impl_->native_write = std::move(native);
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
bool NetworkCoordinator::request_cancel(bool before_table_commit) { return impl_->request_cancel(before_table_commit); }
const std::string &NetworkCoordinator::query_id() const { return impl_->query; }
const std::vector<RemoteAttempt> &NetworkCoordinator::attempts() const { return impl_->task_scheduler->attempts(); }
} // namespace cspark
