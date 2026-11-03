#include "cspark/common/log_record.hpp"
#include "cspark/protocol/log_context.hpp"
#include "cspark/master/dag_scheduler.hpp"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/dispatch_fence.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/materialization.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/storage/uri.hpp"
#include <charconv>
#include <type_traits>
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
    std::shared_ptr<Diagnostics> diagnostics=std::make_shared<Diagnostics>();
    std::unique_ptr<StageOutputTracker> outputs;
    fs::path job;
    std::string query = query_token();
    NetworkOptions options;
    std::shared_ptr<const AdaptivePhysicalPlan> physical_plan;
    bool used = false;
    std::atomic<bool> cancelled{false};
    std::mutex terminal_mutex;
    DispatchFence dispatch_fence{terminal_mutex};
    bool terminal = false, table_handoff_published = false;
    bool table_mode = false;
    bool remote_result = false, remote_result_published = false;
    FileFingerprint remote_result_receipt{};
    std::vector<RemoteResultFile> remote_result_files;
    std::mutex capability_mutex;
    std::map<std::pair<std::string,std::string>,uint32_t> result_capabilities;
    std::vector<ResultManifest> table_outputs;

    std::shared_ptr<DuckDBExecutor> final_executor;
    WallIntervals intervals;
    uint64_t setup_ns = 0, stages_ns = 0, final_fetch_ns = 0, finish_ns = 0, statistics_ns = 0;
    uint64_t control_begin_ns = 0, control_end_ns = 0;
    AqeTelemetry aqe_telemetry;
    AdaptiveDiagnostics adaptive_diagnostics{AdaptiveDiagnostics::configured()};
    uint64_t activated_revision = 0;

    LogContext query_context() const {
        LogContext context;context.request_id=scheduling.request_id;context.query_id=query;context.master_session=scheduling.master_session;return context;
    }
    LogContext attempt_context(const RemoteAttempt &attempt) const {
        auto context=task_log_context(attempt.identity,{scheduling.request_id,attempt.stage_round,scheduling.master_session});
        context.worker=attempt.worker.str();context.incarnation=attempt.incarnation;context.registration=attempt.registration;context.worker_id=attempt.worker_id;
        return context;
    }
    LogContext worker_context(const SchedulingWorker &worker) const {
        auto context=query_context();context.worker=worker.endpoint.str();context.worker_id=worker.worker_id;
        context.incarnation=worker.incarnation;context.registration=worker.registration;return context;
    }
    LogContext result_context(const RemoteResultFile &file) const {
        for(const auto &attempt:task_scheduler->attempts())
            if(attempt.identity==file.identity && attempt.worker.str()==file.owner.str() && attempt.incarnation==file.incarnation)
                return attempt_context(attempt);
        auto context=task_log_context(file.identity,{scheduling.request_id,0,scheduling.master_session});
        context.worker=file.owner.str();context.incarnation=file.incarnation;return context;
    }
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
            if(const auto *sink=cspark_query_trace_directory())if(*sink){directory=fs::path(sink)/job.filename();fs::create_directories(directory);}
            std::ofstream out(directory/"aqe-diagnostics.json");adaptive_diagnostics.write(out);out.close();
            if(!out)throw std::runtime_error("cannot export AQE diagnostics");
        }catch(...){log_stderr("master", "coordinator", "WARN", "aqe_diagnostics_unavailable", "AQE diagnostics export unavailable", {}, query_context());}
        if (aqe_telemetry.enabled()) {
            try {
                auto directory = job;
                // An explicit diagnostic sink survives QueryService result release.
                // No data/checkpoint ownership is transferred to that directory.
                const auto sink = cspark_query_trace_directory();
                if (sink && *sink) {
                    directory = fs::path(sink) / job.filename();
                    fs::create_directories(directory);
                }
                std::ofstream trace(directory / "aqe-trace.json");
                aqe_telemetry.write_trace(trace); trace.close();
                std::ofstream metrics(directory / "aqe-metrics.prom");
                aqe_telemetry.write_metrics(metrics); metrics.close();
                if (!trace || !metrics) throw std::runtime_error("cannot export AQE telemetry");
            } catch (...) { log_stderr("master", "coordinator", "WARN", "aqe_telemetry_unavailable", "AQE telemetry export unavailable", {}, query_context()); }
        }
    }

    std::vector<fs::path> trace_targets() const {
        std::vector<fs::path> targets;
        if(const auto *sink=cspark_query_trace_directory())if(*sink){
            const auto target=fs::absolute(fs::path(sink)/job.filename()).lexically_normal();fs::create_directories(target);targets.push_back(target);
        }
        if(fs::is_directory(job) && (targets.empty() || targets.front()!=job))targets.push_back(job);
        return targets;
    }
    void save_timings(uint64_t cleanup_ns, uint64_t total_ns, ProcessCpu before, ProcessCpu after, const char *outcome="succeeded") noexcept {
        if (!cspark_query_trace_enabled()) return;
        save_aqe_telemetry();
        // Diagnostics must never change the outcome of an already published query.
        try {
            const bool available = before.available && after.available &&
                after.user_ns >= before.user_ns && after.system_ns >= before.system_ns;
            std::ostringstream out;
            out << "{\"version\":2,\"outcome\":\"" << outcome << "\",\"aqe_enabled\":" << (options.aqe_enabled ? "true" : "false")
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
            std::ostringstream wall,control;
            if(intervals.enabled()){
                intervals.write_json(wall);
                task_scheduler->control_timings()->write_intervals(control,control_begin_ns,control_end_ns);
            }
            for(const auto &target:trace_targets())try {
                const auto write=[&](const char *name,const std::string &value){
                    const auto temporary=target/(std::string(".")+name+".tmp");
                    {std::ofstream file(temporary);file<<value;file.close();if(!file)return;}
                    fs::rename(temporary,target/name);
                };
                write("coordinator-timings.json",out.str());
                if(intervals.enabled()){
                    write("coordinator-intervals.json",wall.str());
                    write("control-intervals.json",control.str());
                }
            }catch(...) {} // A released execution directory is not a diagnostic lifetime.
        } catch (const std::exception &error) {
            log_stderr("master", "coordinator", "WARN", "coordinator_timings_unavailable", error.what(), {}, query_context());
        }
    }

    void check_cancelled() const {
        if (cancelled.load()) throw Cancelled();
    }

    bool request_cancel(bool before_table_commit = false) {
        std::unique_lock<std::mutex> lock(terminal_mutex);
        if (cancelled.load()) { dispatch_fence.close_and_wait(lock); return true; }
        if (terminal) {
            const bool accepted = before_table_commit && table_handoff_published;
            if (accepted) dispatch_fence.close_and_wait(lock);
            return accepted;
        }
        cancelled.store(true);
        if (final_executor) final_executor->request_stop();
        dispatch_fence.close_and_wait(lock);
        return true;
    }

    Impl(fs::path directory, NetworkOptions settings, SchedulingHooks hooks, std::shared_ptr<TaskSchedulerImpl> scheduler, fs::path diagnostic_spool)
        : scheduling(std::move(hooks)), scheduler_owner(std::move(scheduler)), job(fs::absolute(directory).lexically_normal()), options(settings) {
        check(bool(scheduler_owner), "master scheduler owner required");
        check(scheduling.discover && (scheduling.reserve && scheduling.release && scheduling.valid && scheduling.accept && scheduling.finish_query), "incomplete scheduling hooks");
        check(options.max_attempts > 0 && options.max_attempts <= 1000 &&
              options.rpc_timeout_ms > 0 && options.rpc_timeout_ms <= 60000 &&
              options.task_timeout_ms > 0 && options.task_timeout_ms <= 3600000 &&
              options.admission_timeout_ms > 0 && options.admission_timeout_ms <= 3600000, "invalid workers/retry/timeout settings");
        fs::create_directories(job.parent_path());
        check(fs::create_directory(job), "job directory already exists");
        auto log_directory=job;
        if(!diagnostic_spool.empty()) {
            const auto owned=fs::absolute(diagnostic_spool)/query;
            try {
                fs::create_directories(owned);
                for(const auto *name:{"events.log","task-timings.log"}) {
                    std::ofstream initial(owned/name);initial.close();
                    check(bool(initial),"cannot create diagnostic spool file");
                    fs::create_hard_link(owned/name,job/name);
                }
                log_directory=owned;diagnostics->owned_directory=owned;
            }catch(...) {note_log_capture_failure();std::error_code ignored;fs::remove_all(owned,ignored);}
        }
        diagnostics->events=AsyncLogFile(log_directory/"events.log",32768);
        diagnostics->task_timings=AsyncLogFile(log_directory/"task-timings.log",32768);
        if(cspark_query_trace_enabled())capture_log([&] {
            for(const auto &target:trace_targets())if(target!=job){
                diagnostics->trace_events=AsyncLogFile(target/"events.log");diagnostics->trace_timings=AsyncLogFile(target/"task-timings.log");break;
            }
        });
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [this] { check_cancelled(); };
        callbacks.submit_fenced = [this](const std::function<void()> &submit) {
            dispatch_fence.run(submit, [this] { check_cancelled(); });
        };
        callbacks.acquire_dispatch = [this] {
            return dispatch_fence.try_acquire([this] { check_cancelled(); });
        };
        callbacks.select_fenced = [this](const std::function<void()> &select) {
            std::unique_lock<std::mutex> lock(terminal_mutex, std::try_to_lock);
            if (!lock) return false;
            check_cancelled();
            select();
            return true;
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
            if(protocol!=2)throw WorkerCapabilityError("Worker does not support result lease protocol 2; upgrade matching Worker before cursor execution");
        };
        // Preparation owns its request and immutable base. This Coordinator has
        // no stateful prepare_attempt; capability cache access is mutex-protected
        // and cancellation is atomic. DAG/output/Attempt transitions stay serial.
        callbacks.concurrent_preparation = [](const RemoteTask &) { return true; };
        callbacks.prepare_task = [](RemoteTask request) { return make_remote_task_snapshot(std::move(request)); };
        callbacks.read_result = [this](const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result) {
            validate_output_candidate(request, result);
            return NetworkClient(worker.endpoint, std::max(3000, options.rpc_timeout_ms)).output_hashes(worker.incarnation, result);
        };
        callbacks.confirm_result = [this](const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result,
            const std::vector<std::string> &hashes) {
            auto selected = std::make_shared<Selected>(select_output(request, worker, result));
            PreparedTaskResult prepared;
            selected->sha256 = hashes;
            prepared.selected = [this, selected] {
                outputs->selected(std::move(*selected));
            };
            return prepared;
        };
        callbacks.event = [this](const RemoteAttempt &attempt) { record(attempt); };
        if (cspark_query_trace_enabled()) callbacks.timing = [this](const RemoteAttempt &attempt,const SchedulingWorker &worker) {
            collect_attempt_timing(attempt,worker);
        };
        task_scheduler = scheduler_owner->create_query(query, options, scheduling, std::move(callbacks));
        try {
            task_scheduler->initialize();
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
        std::string last_state,last_detail;
    };
    std::map<std::tuple<uint32_t,uint32_t,uint32_t,uint64_t>,AttemptClock> attempt_clocks;
    void record(const RemoteAttempt &attempt) noexcept {capture_log([&] {
        const auto &state = attempt.state;
        const auto &detail = attempt.detail;
        auto &clock=attempt_clocks[{attempt.identity.stage_id,attempt.identity.task_id,attempt.identity.attempt_id,attempt.stage_round}];
        if(clock.last_state==state && clock.last_detail==detail)return;
        clock.last_state=state;clock.last_detail=detail;
        const auto wall_ms=[] {return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());};
        if(state=="running" && !clock.started) {clock.started=std::chrono::steady_clock::now();clock.started_ms=wall_ms();}
        if(clock.started && !clock.finished_ms && (state=="selected" || state=="failed" || state=="lost" ||
            state=="fetch_failed" || state=="cancelled" || state=="abandoned")) {
            clock.duration_ns=elapsed(*clock.started);clock.finished_ms=wall_ms();
        }
        LogRecord record("master", "coordinator", "INFO", "attempt_state");
        record.context(attempt_context(attempt)).field("state",state).field("message",detail);
        log_task_field(record,attempt.identity);
        if(clock.started)record.field("started_ms", clock.started_ms);
        if(clock.finished_ms)record.field("finished_ms", clock.finished_ms).field("duration_ns", clock.duration_ns);
        const auto message=log_message(std::move(record));
        diagnostics->events.append(message);if(diagnostics->trace_events)diagnostics->trace_events.append(message);
    });}

    void collect_attempt_timing(const RemoteAttempt &attempt,const SchedulingWorker &worker) noexcept {
        try {
            for(int retry=0;retry<3;++retry) {
                const auto timing=NetworkClient(worker.endpoint,options.rpc_timeout_ms).attempt_timings(worker.incarnation,attempt.identity);
                if(timing.ready) {
                    const auto identity=attempt.identity;const auto round=attempt.stage_round;
                    // Formatting and append happen on the diagnostic writer, not the scheduler.
                    const auto text=[identity,round,timing] {
                        std::ostringstream out;
                        out<<std::quoted(task_name(identity))<<' '<<round<<" CSPARK_ATTEMPT_TIMINGS 1 "<<timing.ready
                            <<' '<<timing.started_ms<<' '<<timing.finished_ms<<' '<<timing.total_ns
                            <<' '<<timing.input_fetch_ns<<' '<<timing.task_execute_ns<<' '<<timing.publication_ns;
                        return out.str();
                    };
                    const auto bytes=sizeof(identity)+identity.query_id.capacity()+sizeof(timing)+128;
                    diagnostics->task_timings.append_deferred(text,bytes);
                    if(diagnostics->trace_timings)diagnostics->trace_timings.append_deferred(text,bytes);return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        } catch(const std::exception &error) {
            log_stderr("master", "coordinator", "WARN", "attempt_timings_unavailable", error.what(), {{"task", task_name(attempt.identity)}}, attempt_context(attempt));
        }
    }

    void validate_output_candidate(const RemoteTask &request, const ResultManifest &result) const {
        check_cancelled();
        const auto &spec = request.spec;
        check(result.identity == spec.identity, "result identity/operation mismatch");
        validate_result_layout(spec, result);
        for (const auto &file : result.outputs) {
            check(file.path.parent_path() == "/objects" && file.path.filename().string() ==
                  remote_task_key(spec.identity) + output_suffix(file.port, file.partition), "unexpected artifact key");
        }
    }
    Selected select_output(const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result) {
        validate_output_candidate(request, result);
        Selected selected{result, {}, worker, {}};
        for (const auto &file : result.outputs) {
            selected.sources.push_back({worker.endpoint, file.path.filename().string(), file.bytes,
                {}, "", InputOrigin::ExchangeOutput});
        }
        return selected;
    }

    fs::path execute(const ExecutionPlan &original_plan, std::shared_ptr<const ExecutionPlanSnapshot> definition) {
        auto phase_start = std::chrono::steady_clock::now();
        auto setup_trace=intervals.scope("setup");
        auto validation_trace=intervals.scope("setup_validation");
        check_cancelled();
        check(!used, "coordinator instances run one query only");
        check(!definition || definition->query() == query,"execution definition belongs to another query");
        auto active_plan = definition ? std::move(definition) : make_plan_snapshot(original_plan, query);
        const auto plan = [&]() -> const ExecutionPlan & { return active_plan->plan(); };
        validate_output_action(*active_plan, table_mode);
        if (remote_result) {
            for (const auto &stage : plan().stages)
                check(!is_table_output(stage), "partitioned query cannot publish table writes");
        }

        if (table_mode) {
            const auto sink = std::find_if(plan().stages.begin(), plan().stages.end(), [&](const auto &s) { return s.id == plan().result_stage; });
            check(sink != plan().stages.end() && is_table_output(*sink),
                "table handoff requires table-output result stage");
        }
        validation_trace.stop();
        auto detail_started=std::chrono::steady_clock::now();
        auto records_trace=intervals.scope("setup_identity");
        used = true;
        const auto &original_sha256 = active_plan->sha256();
        records_trace.stop();detail_started=std::chrono::steady_clock::now();
        setup_ns = elapsed(phase_start);
        setup_trace.stop();
        phase_start = std::chrono::steady_clock::now();
        auto stages_trace=intervals.scope("stages");
        control_begin_ns = task_scheduler->control_timings()->now();
        outputs = std::make_unique<StageOutputTracker>(active_plan, query,
            original_sha256, job, scheduling.request_id, scheduling.master_session);
        auto find_stage = [&](uint32_t id) -> const PlanStage & {
            const auto found = std::find_if(plan().stages.begin(), plan().stages.end(), [&](const auto &item) { return item.id == id; });
            check(found != plan().stages.end(), "lineage stage missing"); return *found;
        };
        std::map<std::pair<uint32_t,uint32_t>, std::shared_ptr<const StageTaskBase>> task_bases;
        auto make_request_factory = [&](const PlanStage &planned) -> std::function<RemoteTask(const TaskIdentity &)> {
            std::map<uint32_t, std::shared_ptr<const StageTaskBase>> bases;
            std::map<uint32_t, const PlanTask *> tasks;
            for (const auto &task : planned.tasks) {
                auto &base = task_bases[{planned.id, task.native_variant}];
                if (!base) base = active_plan->task_base(planned.id,task.native_variant);
                bases.emplace(task.native_variant, base);
                tasks.emplace(task.id, &task);
            }
            return [snapshot = active_plan, inputs = outputs->inputs(planned.id), bases = std::move(bases),
                    tasks = std::move(tasks), master_session = scheduling.master_session, control = task_scheduler->control_timings()](const TaskIdentity &identity) {
                check(snapshot && identity.query_id == snapshot->query(), "task factory query mismatch");
                auto task_build_timer = control->measure(ControlTimings::TaskBuild);
                const auto &task = *tasks.at(identity.task_id);
                RemoteTask request;
                request.spec = bases.at(task.native_variant)->bind(task, identity, "/network/output");
                request.spec.inputs.clear();
                for (const auto &input : task.inputs) {
                    if (!input.uri.empty() || input.empty) {
                        request.spec.inputs.push_back({{}, 0, input.uri, input.empty});
                        request.spec.inputs.back().range = input.range;
                        request.files.push_back({}); continue;
                    }
                    RemoteFile file;
                    check(input.producer.has_value(), "input requires Worker-readable storage or selected producer");
                    {
                        std::string sha256;
                        const auto &ref = *input.producer;
                        const auto &selected = *inputs.at({ref.stage_id, ref.task_id});
                        const auto found = std::find_if(selected.local.outputs.begin(), selected.local.outputs.end(),
                            [&](const auto &output) { return output.port == ref.port && output.partition == ref.partition; });
                        check(found != selected.local.outputs.end(), "unknown output port/partition");
                        const auto offset = static_cast<size_t>(found - selected.local.outputs.begin());
                        file = selected.sources.at(offset);
                        sha256 = selected.sha256.at(offset);
                        const auto index = static_cast<uint32_t>(request.files.size());
                        request.input_sha256.emplace(index, sha256);
                        for (const auto &port : task.input_ports) if ((port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::PartitionPairs) &&
                            std::find(port.inputs.begin(), port.inputs.end(), index) != port.inputs.end())
                            request.broadcast_inputs.emplace(index, sha256);
                    }
                    request.spec.inputs.push_back({fs::path("/network") /
                        ("input-" + std::to_string(request.files.size()) + ".parquet"), file.bytes});
                    request.spec.inputs.back().range = input.range;
                    request.files.push_back(std::move(file));
                }
                for(const auto &port:task.input_ports) {
                    if(port.kind!=PartitionReadKind::Broadcast && port.kind!=PartitionReadKind::PartitionPairs)continue;
                    BroadcastObject object;object.port=port.port;
                    std::ostringstream identity_key;
                    identity_key << std::quoted(master_session) << ' ' << std::quoted(snapshot->query()) << ' '
                        << snapshot->sha256() << ' ' << port.exchange << ' ' << static_cast<unsigned>(port.kind);
                    const auto *fragment=task_native_fragment(request.spec);
                    check(fragment,"broadcast requires native input schema");
                    const auto source=std::find_if(fragment->sources.begin(),fragment->sources.end(),
                        [&](const auto &value){return value.port==port.port;});
                    check(source!=fragment->sources.end(),"broadcast input schema missing");object.schema=source->schema;
                    // Producer output coordinates distinguish exchanges whose numeric
                    // IDs are local to different stages; no endpoint participates.
                    for(auto index:port.inputs) {
                        const auto &input=task.inputs.at(index);if(input.empty)continue;
                        check(input.producer.has_value(),"broadcast requires selected output");
                        const auto &ref=*input.producer;
                        const auto &selected=*inputs.at({ref.stage_id,ref.task_id});
                        object.blocks.push_back({index,selected.local.identity,selected.worker.incarnation,ref.port,ref.partition});
                        identity_key << ' ' << ref.stage_id << ' ' << ref.port;
                    }
                    object.id=fingerprint_bytes(identity_key.str()).sha256;
                    object.version=broadcast_version(request,object);
                    request.broadcasts.push_back(std::move(object));
                }
                return request;
            };
        };
        DAGScheduler dag(active_plan, *outputs);
        DAGScheduler::Callbacks dag_callbacks;
        std::set<uint32_t> checked_stages;
        std::optional<AdaptivePlanState> adaptive_writer;
        dag_callbacks.prepare = [&](uint32_t id) {
            adaptive_diagnostics.context(id,0);
            if(!options.aqe_enabled){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled);return;}
            if(table_mode){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::TableBypass);return;}
            if(!checked_stages.insert(id).second){adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::AlreadyChecked);return;}
            adaptive_diagnostics.context(id,activated_revision+1);
            AdaptiveDiagnostics::Scope preparation(&adaptive_diagnostics,AdaptivePhase::Preparation);
            // Independent branches are separate AQE read groups. Each revision
            // is validated and installed against its own complete source pair.
            const auto &initial = find_stage(id);
            std::set<std::pair<uint32_t,uint32_t>> source_groups;
            for (const auto &read : initial.shuffle_reads) {
                if (read.revision || read.tasks.size() < 2) continue;
                const auto task = std::find_if(initial.tasks.begin(),initial.tasks.end(),[&](const auto &t){return t.id == read.tasks.front();});
                std::set<uint32_t> sources;
                for (const auto &input : read.inputs) {
                    const auto port = std::find_if(task->input_ports.begin(),task->input_ports.end(),[&](const auto &p){return p.port == input.port;});
                    sources.insert(task->inputs.at(port->inputs.front()).producer->stage_id);
                }
                if (!sources.empty() && sources.size() <= 2) source_groups.emplace(*sources.begin(),sources.size()==2 ? *sources.rbegin() : UINT32_MAX);
                else adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::UnsupportedShape,AdaptiveRule::Coalesce,{},0,0,"unsupported-compatible-source-count");
            }
            if(physical_plan && physical_plan->regions.count(id) && source_groups.empty() && !initial.tasks.empty()) {
                std::set<uint32_t> sources;
                for(const auto &input:initial.tasks.front().inputs)if(input.producer)sources.insert(input.producer->stage_id);
                if(sources.size()==2)source_groups.emplace(*sources.begin(),*sources.rbegin());
            }
            const auto prepare_one = [&](const Materialization *read_source, const Materialization *read_secondary) {
            const auto &sink = find_stage(id);
            if (!sink.native_fragment || sink.tasks.empty() || sink.tasks[0].inputs.empty() ||
                !sink.tasks[0].inputs[0].producer) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::UnsupportedShape);return;}
            const Materialization *materialized = nullptr, *secondary = nullptr;
            auto adaptive_rules = options.aqe_rules;
            if(read_source && read_secondary && physical_plan && physical_plan->regions.count(id)) {
                materialized=read_source;secondary=read_secondary;
            } else if (!sink.shuffle_reads.empty()) {
                if (!adaptive_rules.coalesce) {
                    adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::Disabled,AdaptiveRule::Coalesce); return;
                }
                materialized = read_source; secondary = read_secondary;
            } else if (sink.native_fragment && sink.physical_read) {
                if (!adaptive_rules.coalesce || sink.tasks[0].input_ports.size() != 1) return;
                materialized = outputs->materialization(sink.tasks[0].inputs[0].producer->stage_id);
            }
            if (!materialized || ((sink.shuffle_reads.empty() && !sink.physical_read) && !secondary)) {adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::MissingMaterialization);return;}
            for(const auto *source:{materialized,secondary})if(source)
                adaptive_diagnostics.record(AdaptivePhase::InputSnapshot,AdaptiveOutcome::Observed,AdaptiveRule::None,source->statistics.stage_id,source->generation,source->blocks.size());
            if(!adaptive_writer) {
                auto init_timer=task_scheduler->control_timings()->measure(ControlTimings::AqeRecord);
                AqeTelemetry::Scope writer_init(&aqe_telemetry,AqeTelemetry::RecordWriterInit);
                adaptive_writer.emplace(active_plan);
            }
            AdaptiveDecisionDiagnostic choice;
            aqe_telemetry.context(id,activated_revision+1);
            check_cancelled();
            AdaptiveDiagnostics::Scope proof_scope(&adaptive_diagnostics,AdaptivePhase::ProofValidation);
            auto candidate_bases=task_bases;
            std::set<std::pair<uint32_t,uint32_t>> admitted_computations;
            auto decision=adaptive_writer->select_and_append(plan(),id,*materialized,secondary,adaptive_rules,&choice,
                physical_plan.get(),[&](const AdaptivePlanRevision &candidate) {
                    check_cancelled();
                    for(const auto stage_id:candidate.revised_stages) {
                        const auto revised=std::find_if(candidate.plan().stages.begin(),candidate.plan().stages.end(),
                            [&](const auto &stage){return stage.id==stage_id;});
                        check(revised!=candidate.plan().stages.end(),"adaptive revised stage missing");
                        const auto &previous=find_stage(stage_id);
                        for(const auto &task:revised->tasks) {
                            auto &base=candidate_bases[{revised->id,task.native_variant}];
                            // Task domains change independently of computation. Reuse
                            // only an exactly identical fragment and table action.
                            const bool same_computation=task.native_variant<=previous.native_variants.size() &&
                                same_native_task_fragment(plan_native_fragment(*revised,task),plan_native_fragment(previous,task)) &&
                                bool(revised->table_output)==bool(previous.table_output) &&
                                (!revised->table_output || (revised->table_output->port==previous.table_output->port &&
                                    revised->table_output->schema==previous.table_output->schema));
                            if(admitted_computations.insert({revised->id,task.native_variant}).second && (!base || !same_computation)) {
                                base=candidate.snapshot->task_base(revised->id,task.native_variant);
                            }
                            const auto spec=base->bind(task,{query,revised->id,task.id,0},"/network/output");
                            if(!task_scheduler->supports_task_locked(spec))return false;
                        }
                    }
                    return true;
                },&aqe_telemetry,task_scheduler->control_timings().get());
            const AdaptiveOutcome outcomes[]={AdaptiveOutcome::Disabled,AdaptiveOutcome::NoCandidate,AdaptiveOutcome::Selected,AdaptiveOutcome::NotReached};
            if(decision && decision->rule!=AdaptiveRule::Coalesce)
                adaptive_diagnostics.record(AdaptivePhase::Candidate,AdaptiveOutcome::Selected,decision->rule);
            else adaptive_diagnostics.record(AdaptivePhase::Candidate,outcomes[size_t(choice.coalesce)],AdaptiveRule::Coalesce,{},0,0,choice.coalesce_reason.c_str());
            if(!decision) {
                if(choice.coalesce_reason=="revision-budget")
                    adaptive_diagnostics.record(AdaptivePhase::ProofValidation,AdaptiveOutcome::BudgetRejected);
                return;
            }
            proof_scope.complete();
            auto activate_timer = task_scheduler->control_timings()->measure(ControlTimings::AqeActivate);
            aqe_telemetry.context(id, ++activated_revision);
            AqeTelemetry::Scope activation(&aqe_telemetry, AqeTelemetry::Activation);
            AdaptiveDiagnostics::Scope activation_scope(&adaptive_diagnostics,AdaptivePhase::Activation);
            const auto validated = adaptive_writer->validated_plan();
            // Retain the same immutable version used by admission. All owners
            // prepare/install on this serialized turn without copying the graph.
            auto next_plan = decision->snapshot;
            AdaptiveDiagnostics::Scope stage_scope(&adaptive_diagnostics,AdaptivePhase::StageInstall);
            dag.replace_unstarted_tasks(next_plan, decision->revised_stages, [&] {
                AdaptiveDiagnostics::Scope output_scope(&adaptive_diagnostics,AdaptivePhase::OutputInstall);
                outputs->replace_unstarted_tasks(next_plan->plan(), decision->revised_stages, &aqe_telemetry, &validated);
                output_scope.complete();
            }, &aqe_telemetry);
            stage_scope.complete();
            AqeTelemetry::Scope install(&aqe_telemetry, AqeTelemetry::CoordinatorInstall);
            AdaptiveDiagnostics::Scope coordinator_scope(&adaptive_diagnostics,AdaptivePhase::CoordinatorInstall);
            active_plan.swap(next_plan);
            task_bases.swap(candidate_bases); // In-flight Tasks retain their previous immutable bases.
            coordinator_scope.complete();activation_scope.complete();
            };
            if (source_groups.empty()) prepare_one(nullptr,nullptr);
            else for (const auto &sources : source_groups) {
                const auto *left = outputs->materialization(sources.first);
                const auto *right = sources.second == UINT32_MAX ? nullptr : outputs->materialization(sources.second);
                if (!left || (sources.second != UINT32_MAX && !right)) {
                    adaptive_diagnostics.record(AdaptivePhase::Eligibility,AdaptiveOutcome::MissingMaterialization,AdaptiveRule::Coalesce); continue;
                }
                adaptive_diagnostics.context(id,activated_revision+1);
                prepare_one(left,right);
            }
            preparation.complete();
        };
        dag_callbacks.make_task_factory = make_request_factory;
        dag_callbacks.worker_lost = [&](const SchedulingWorker &worker) {
            check_cancelled();
            std::set<uint32_t> affected;
            for (const auto &identity : outputs->on_worker(worker)) {
                if (dag.output_lost(identity, *task_scheduler, dag_callbacks, "Worker instance lost; output revoked"))
                    affected.insert(identity.stage_id);
            }
            return std::vector<uint32_t>(affected.begin(), affected.end());
        };
        dag.run(*task_scheduler, dag_callbacks);
        control_end_ns = task_scheduler->control_timings()->now();
        stages_ns = elapsed(phase_start);
        stages_trace.stop();
        phase_start = std::chrono::steady_clock::now();
        auto fetch_trace=intervals.scope("final_fetch");
        std::vector<Selected> results;
        std::vector<fs::path> result_files;
        while (true) {
            results = outputs->completed(plan().result_stage);
            const auto missing = prepare_result_files(results, plan().result_port, result_files);
            if (!missing) break;
            if (remote_result) discard_remote_results();
            dag.output_lost(*missing, *task_scheduler, dag_callbacks, remote_result ?
                "final result retention unavailable; DAGScheduler resubmission" :
                "final Worker output unavailable; DAGScheduler resubmission");
            dag.run(*task_scheduler, dag_callbacks);
        }
        final_fetch_ns = elapsed(phase_start);
        fetch_trace.stop();
        phase_start = std::chrono::steady_clock::now();
        auto finish_trace=intervals.scope("finish");
        const auto &result_stage = find_stage(plan().result_stage);
        const bool ordered_result=result_stage.native_fragment->range && result_stage.native_fragment->range->role==NativeRangeRole::Sort && result_stage.native_fragment->partitioning.scope==NativePartitionScope::RangeSort;
        const auto output = table_mode ? finish_table(results) :
                (remote_result ? finish_remote_partitioned() : finish(result_files,ordered_result));
        finish_ns = elapsed(phase_start);
        finish_trace.stop();
        // Publish diagnostics only after successful query publication, from the final
        // selection set (including lineage and final-fetch recomputations).
        const auto statistics_started = std::chrono::steady_clock::now();
        try {
            std::ostringstream diagnostic;
            diagnostic << "cspark_stage_statistics 1\nvalidity published_query_only\n";
            for (const auto &planned : plan().stages) {
                if (is_table_output(planned)) {
                    diagnostic << "stage " << planned.id << " unsupported write_table\n";
                    continue;
                }
                const auto *materialized = outputs->materialization(planned.id);
                check(materialized != nullptr, "missing published Stage materialization");
                diagnostic << encode_stage_statistics(materialized->statistics);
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
            log_stderr("master", "coordinator", "WARN", "stage_statistics_unavailable", error.what(), {}, query_context());
        }
        statistics_ns = elapsed(statistics_started);
        intervals.record("statistics",statistics_started);
        return output;
    }

    void cleanup() noexcept {
        // Resource cleanup cannot change an already published result or query error.
        auto detail_started=std::chrono::steady_clock::now();
        try {
            // If detaching fails, do not delete resources still reachable by
            // scheduler callbacks. Cleanup must not replace the query outcome.
            task_scheduler->detach();
            if (outputs) outputs->retire();
            intervals.record("cleanup_detach",detail_started);detail_started=std::chrono::steady_clock::now();
            AsyncLogFile log(job/"cleanup.log");
            // A prepared publication may already be durable; never revoke its
            // references on uncertain publication. Unpublished holds are garbage.
            try {
                if(remote_result && !remote_result_published) {
                    std::set<std::pair<std::string,std::string>> released;
                    for(const auto &file:remote_result_files) {
                        if(!released.emplace(file.owner.str(),file.incarnation).second)continue;
                        try {NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms)).release_results(file.incarnation,query);}
                        catch(const std::exception &error) {capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "remote_result_retained")
                            .field("message", error.what()).context(result_context(file))
                            .field("retention", "until_expiry"));});}
                    }
                }
            } catch (const std::exception &error) {
                capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "remote_result_cleanup_unconfirmed")
                    .field("message", error.what()).context(query_context()));});
            }
            const auto workers = task_scheduler->cleanup_workers();
            for (const auto &node : workers) {
                if (node.incarnation.empty()) continue;
                bool closed = false;
                try {
                    for (int retry = 0; retry < 3; ++retry) {
                        closed = task_scheduler->close_query(node);
                        if (closed) break;
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    }
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "INFO", "worker_query_close")
                        .field("message", "").context(worker_context(node)).field("state", closed ? "closed" : "draining"));});
                } catch (const std::exception &error) {
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "worker_query_close_unconfirmed")
                        .field("message", error.what()).context(worker_context(node)));});
                }
                try {
                    if (scheduling.finish_query) scheduling.finish_query(node,query,closed);
                } catch (const std::exception &error) {
                    // This registration's ledger remains unconfirmed. Continue
                    // closing other Workers and draining local file readers.
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "worker_resource_cleanup_unconfirmed")
                        .field("message", error.what()).context(worker_context(node)));});
                }
            }
            intervals.record("cleanup_workers",detail_started);detail_started=std::chrono::steady_clock::now();
            {
                std::lock_guard<std::mutex> lock(terminal_mutex);
                final_executor.reset();
            }
            if (outputs) outputs->release();
            for (const auto &name : {"mirror", "recovered", "final-input", "spill", "result.tmp.parquet"}) {
                std::error_code error;
                const auto removed=fs::remove_all(job / name, error);
                if(!removed && !error)continue;
                capture_log([&] {log.append(LogRecord("master", "coordinator", error ? "WARN" : "INFO", "local_cleanup")
                    .field("message", error.message()).context(query_context()).field("path", name)
                    .field("state", error ? "unconfirmed" : "removed"));});
            }
            intervals.record("cleanup_files",detail_started);

        } catch (...) {
            // Files and log may be unavailable (e.g. disk failure); no success claim.
            log_stderr("master", "coordinator", "WARN", "query_cleanup_unconfirmed", "query cleanup could not finish", {}, query_context());
        }
    }

    fs::path finish_table(const std::vector<Selected> &selected) {
        const auto directory = job / "table-output";
        check(fs::create_directory(directory), "table output directory exists");
        std::vector<ResultManifest> selected_outputs;
        for (const auto &task : selected) {
            check_cancelled();
            auto manifest = task.local;
            check(is_table_output(manifest) && manifest.outputs.size() == 1, "invalid selected table output");
            auto &file = manifest.outputs.front();
            const auto destination = directory / (task_name(manifest.identity) + ".parquet");
            const auto receipt = publish_local_file(file.path, destination);
            check(receipt.bytes == file.bytes, "table output size changed");
            file.path = destination;
            selected_outputs.push_back(std::move(manifest));
        }
        // Selection is a process-local handoff. Transaction/Catalog owns durable
        // operation identity, file registration and commit confirmation.
        std::lock_guard<std::mutex> lock(terminal_mutex);
        check_cancelled();
        table_outputs = std::move(selected_outputs);
        table_handoff_published = true;
        terminal = true;
        return directory;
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
    void retain_result_file(const Selected &item, size_t index) {
        const auto &file = item.local.outputs.at(index);
        check(remote_result_files.size() < 10000, "remote result file limit");
        const auto key = remote_task_key(item.local.identity) + "-result-" + std::to_string(index) + "-held";
        // Record the attempted hold before RPC so an unknown reply is still released.
        remote_result_files.push_back({item.local.identity, static_cast<uint32_t>(index),
            item.worker.endpoint, item.worker.incarnation, key, file.bytes, item.sha256.at(index)});
        const auto held = NetworkClient(item.worker.endpoint, std::max(3000, options.rpc_timeout_ms))
            .retain_result(item.worker.incarnation, item.local, static_cast<uint32_t>(index),
                item.sha256.at(index), 3600000);
        check(held == key, "unexpected retained result key");
    }
    bool download_result_file(Selected &item, size_t index) {
        auto &file = item.local.outputs.at(index);
        file.path = job / "final-input" / remote_task_key(item.local.identity) /
            output_file_name(file.port, file.partition);
        if (fs::is_regular_file(file.path)) {
            const auto fingerprint = fingerprint_local_file(file.path, [this] { check_cancelled(); });
            if (fingerprint.bytes == file.bytes && fingerprint.sha256 == item.sha256.at(index)) return true;
            fs::remove(file.path);
        }
        const auto &source = item.sources.at(index);
        fs::create_directories(file.path.parent_path());
        NetworkClient(source.owner, std::max(3000, options.rpc_timeout_ms))
            .download(source.key, file.bytes, file.path, [this] { check_cancelled(); });
        if (fingerprint_local_file(file.path, [this] { check_cancelled(); }).sha256 != item.sha256.at(index)) {
            fs::remove(file.path);
            return false;
        }
        return true;
    }
    std::optional<TaskIdentity> prepare_result_files(std::vector<Selected> &selected, uint32_t port,
        std::vector<fs::path> &local_files) {
        check(remote_result_files.empty(), "remote result preparation was not retired");
        local_files.clear();
        // Both delivery adapters consume the same ordered, selected output set.
        // A failure identifies its exact producer; only DAGScheduler repairs it.
        for (auto &item : selected) for (size_t i = 0; i < item.local.outputs.size(); ++i) {
            const auto &file = item.local.outputs[i];
            if (!table_mode && file.port != port) continue;
            check_cancelled();
            try {
                if (remote_result) retain_result_file(item, i);
                else {
                    if (!download_result_file(item, i)) return item.local.identity;
                    if (!table_mode) local_files.push_back(file.path);
                }
            } catch (const NetworkError &) {
                check_cancelled();
                return item.local.identity;
            }
        }
        if (remote_result) {
            check(!remote_result_files.empty(), "empty remote result selection");
            for (const auto &file : remote_result_files) {
                check_cancelled();
                try { NetworkClient(file.owner, std::max(3000, options.rpc_timeout_ms))
                    .renew_result(file.incarnation, file.key, 3600000); }
                catch (const NetworkError &) { check_cancelled(); return file.identity; }
            }
        }
        return {};
    }
    fs::path publish_result(const fs::path &staged, const fs::path &result) {
        // Both read-result forms publish at the same cancellation boundary.
        // Table handoff retains its separate transaction intent/receipt contract.
        std::lock_guard<std::mutex> lock(terminal_mutex);
        check_cancelled();
        fs::rename(staged, result);
        terminal = true;
        return result;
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
        auto receipt=fingerprint_bytes(text);
        {
            std::lock_guard<std::mutex> lock(terminal_mutex);
            check_cancelled();
            remote_result_receipt=std::move(receipt);
            remote_result_published=true;terminal=true;
        }
        // Explicit diagnostics cannot decide publication or prevent handoff.
        const auto *result_sink=std::getenv("CSPARK_AQE_TELEMETRY_DIR");
        if(!result_sink && cspark_query_trace_enabled())result_sink=cspark_query_trace_directory();
        if(const auto sink=result_sink;sink && *sink) {
            try {
                const auto directory=fs::path(sink)/job.filename();fs::create_directories(directory);
                std::ofstream out(directory/"result-remote.txt");out<<text;out.close();
                if(!out)log_stderr("master","coordinator","WARN","remote_result_diagnostics_unavailable","remote result diagnostics unavailable",{},query_context());
            } catch(...) {log_stderr("master","coordinator","WARN","remote_result_diagnostics_unavailable","remote result diagnostics unavailable",{},query_context());}
        }
        return {};

    }
    fs::path finish(const std::vector<fs::path> &files, bool ordered) {
        check_cancelled();
        const auto temporary = job / "result.tmp.parquet";
        if (files.size() == 1) {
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
            executor->query("COPY (SELECT * FROM input) TO " + sql_string(temporary.string()) + " (FORMAT PARQUET)");
        }
        return publish_result(temporary, job / "result.parquet");
    }
};

NetworkCoordinator::NetworkCoordinator(fs::path job, NetworkOptions options, SchedulingHooks scheduling, std::shared_ptr<TaskSchedulerImpl> scheduler, fs::path diagnostic_spool)
    : impl_(std::make_unique<Impl>(std::move(job), options, std::move(scheduling), std::move(scheduler),std::move(diagnostic_spool))) {}
NetworkCoordinator::~NetworkCoordinator() = default;
fs::path NetworkCoordinator::run(const ExecutionPlan &plan, std::shared_ptr<const ExecutionPlanSnapshot> snapshot) {
    const auto started = std::chrono::steady_clock::now();
    const auto cpu_before = Impl::process_cpu();
    const char *outcome="failed";
    auto trace_guard=trace_finally([&]() noexcept {
        if(!cspark_query_trace_enabled())return;
        if(impl_->control_begin_ns && !impl_->control_end_ns)impl_->control_end_ns=impl_->task_scheduler->control_timings()->now();
        impl_->setup_ns=impl_->intervals.duration_ns("setup");
        impl_->stages_ns=impl_->intervals.duration_ns("stages");
        impl_->final_fetch_ns=impl_->intervals.duration_ns("final_fetch");
        impl_->finish_ns=impl_->intervals.duration_ns("finish");
        impl_->save_timings(impl_->intervals.duration_ns("cleanup"),Impl::elapsed(started),cpu_before,
            Impl::process_cpu(),std::strcmp(outcome,"failed")==0 && impl_->cancelled.load()?"cancelled":outcome);
    });
    try {
        const auto result = impl_->execute(plan,std::move(snapshot));
        auto cleanup_trace=impl_->intervals.scope("cleanup");
        impl_->cleanup();
        cleanup_trace.stop();outcome="succeeded";
        return result;
    }
    catch (...) {
        if(impl_->control_begin_ns && !impl_->control_end_ns)impl_->control_end_ns=impl_->task_scheduler->control_timings()->now();
        std::error_code statistics_error;
        fs::remove(impl_->job / "stage-statistics.txt", statistics_error);
        fs::remove(impl_->job / "stage-statistics.tmp", statistics_error);
        {
            std::lock_guard<std::mutex> lock(impl_->terminal_mutex);
            impl_->terminal = true;
        }
        std::error_code ignored;
        fs::remove(impl_->job / "result.tmp.parquet", ignored);
        auto cleanup_trace=impl_->intervals.scope("cleanup");
        impl_->task_scheduler->abandon(impl_->cancelled.load());
        impl_->cleanup();
        cleanup_trace.stop();

        if (impl_->cancelled.load()) throw Cancelled();
        throw;
    }
}
DeliveredQueryResult NetworkCoordinator::execute_result(const ExecutionPlan &plan, QueryResultDelivery delivery) {
    return execute_result_impl(plan,delivery,{});
}
DeliveredQueryResult NetworkCoordinator::execute_result_impl(const ExecutionPlan &plan,
    QueryResultDelivery delivery, std::shared_ptr<const ExecutionPlanSnapshot> snapshot) {
    check(delivery == QueryResultDelivery::LocalFile || delivery == QueryResultDelivery::RemotePartitions,
        "unknown query result delivery");
    check(!impl_->table_mode, "query delivery cannot publish a table handoff");
    impl_->remote_result = delivery == QueryResultDelivery::RemotePartitions;
    auto artifact = run(plan,std::move(snapshot));
    if (impl_->remote_result) check(impl_->remote_result_published && !impl_->remote_result_files.empty(), "remote execution did not publish its files");
    auto receipt=impl_->remote_result?impl_->remote_result_receipt:fingerprint_local_file(artifact);
    return {std::move(artifact), std::move(impl_->remote_result_files),receipt.bytes,std::move(receipt.sha256)};
}
DeliveredQueryResult NetworkCoordinator::execute_result(const CompiledQuery &plan, QueryResultDelivery delivery) {
    impl_->physical_plan=plan.adaptive;
    struct ReleasePlanning { std::shared_ptr<const AdaptivePhysicalPlan> &context; ~ReleasePlanning(){context.reset();} } release{impl_->physical_plan};
    return execute_result(static_cast<const ExecutionPlan &>(plan),delivery);
}
DeliveredQueryResult NetworkCoordinator::execute_result(std::shared_ptr<const ExecutionPlanSnapshot> plan,
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive, QueryResultDelivery delivery) {
    check(bool(plan),"missing execution definition");
    impl_->physical_plan=std::move(adaptive);
    struct ReleasePlanning { std::shared_ptr<const AdaptivePhysicalPlan> &context; ~ReleasePlanning(){context.reset();} } release{impl_->physical_plan};
    // Keep the argument owner alive while run borrows its plan reference.
    return execute_result_impl(plan->plan(),delivery,plan);
}
fs::path NetworkCoordinator::execute(const CompiledQuery &plan) {
    return execute_result(plan,QueryResultDelivery::LocalFile).artifact;
}
fs::path NetworkCoordinator::execute(const ExecutionPlan &plan) {
    return execute_result(plan, QueryResultDelivery::LocalFile).artifact;
}
std::vector<ResultManifest> NetworkCoordinator::execute_table(const ExecutionPlan &plan) {
    impl_->table_mode = true;
    run(plan);
    return impl_->table_outputs;
}
std::vector<ResultManifest> NetworkCoordinator::execute_table(std::shared_ptr<const ExecutionPlanSnapshot> plan) {
    check(bool(plan),"missing execution definition");
    impl_->table_mode = true;
    run(plan->plan(),plan);
    return impl_->table_outputs;
}
bool NetworkCoordinator::request_cancel(bool before_table_commit) { return impl_->request_cancel(before_table_commit); }
std::shared_ptr<const NetworkCoordinator::Diagnostics> NetworkCoordinator::diagnostics() const {return impl_->diagnostics;}
const std::string &NetworkCoordinator::query_id() const { return impl_->query; }
const std::vector<RemoteAttempt> &NetworkCoordinator::attempts() const { return impl_->task_scheduler->attempts(); }
} // namespace cspark
