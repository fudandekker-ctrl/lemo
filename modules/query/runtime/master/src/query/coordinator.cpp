#include "lemo/common/environment.hpp"
#include "table_attempt_observation.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/scheduler/native_stage_input.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/master/shuffle_metadata.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/dispatch_fence.hpp"
#include "result_retention.hpp"
#include "broadcast_description.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/adaptive/stage_statistics.hpp"
#include "lemo/master/materialization.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/plan/broadcast_coverage.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/uri.hpp"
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

namespace lemo {
namespace fs = std::filesystem;
namespace {
struct AbortBeforeGraphWrite {};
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

struct QueryMaterializationScope::Impl {
    std::string query = query_token();
    bool active = false, closed = false;
    std::shared_ptr<TaskSchedulerQuery> predecessor;
    struct Producer {
        std::shared_ptr<const ExecutionPlanSnapshot> plan;
        std::shared_ptr<const NativeJobCompilation> compilation;
        std::shared_ptr<StageOutputTracker> outputs;
    };
    std::vector<Producer> producers;
    struct Cleanup {
        std::shared_ptr<TaskSchedulerQuery> scheduler;
        SchedulingHooks hooks;
        std::shared_ptr<StageOutputTracker> outputs;
        fs::path directory;
    };
    std::vector<Cleanup> cleanup;
};
QueryMaterializationScope::QueryMaterializationScope() : impl_(std::make_unique<Impl>()) {}
QueryMaterializationScope::~QueryMaterializationScope() { close(); }
void QueryMaterializationScope::close() noexcept {
    if (impl_->closed) return;
    impl_->closed = true;
    try {
        if (impl_->predecessor) impl_->predecessor->detach();
        for (auto &entry : impl_->cleanup) entry.scheduler->detach();
        // Fence every metadata reader before releasing any source ledger.
        for (auto &entry : impl_->cleanup) if (entry.outputs) entry.outputs->retire();
    }
    catch (...) { return; } // Never release files while a callback can still read them.
    // All action owners must have drained before the SQL owner releases the
    // shared namespace. Include every registration, not only the last Job.
    std::set<std::tuple<std::string, std::string, std::string>> closed;
    for (auto &entry : impl_->cleanup) {
        try {
            for (const auto &worker : entry.scheduler->cleanup_workers()) {
                const auto key = std::make_tuple(worker.endpoint.str(), worker.incarnation, worker.registration);
                if (!closed.insert(key).second) continue;
                bool confirmed = false;
                try { confirmed = entry.scheduler->close_query(worker); }
                catch (...) {}
                capture_log([&] {
                    LogContext context; context.query_id = impl_->query;
                    context.worker = worker.endpoint.str(); context.incarnation = worker.incarnation;
                    context.registration = worker.registration;
                    AsyncLogFile(entry.directory / "cleanup.log").append(LogRecord("master", "coordinator", "INFO", "worker_query_close")
                        .context(context).field("state", confirmed ? "closed" : "draining")
                        .field("scope", "sql_materializations"));
                });
                if (entry.hooks.finish_query) entry.hooks.finish_query(worker, impl_->query, confirmed);
            }
            if (entry.outputs) entry.outputs->release();
            for (const auto *name : {"mirror", "recovered", "final-input", "partition-keys", "spill", "result.tmp.parquet"}) {
                std::error_code ignored;
                fs::remove_all(entry.directory / name, ignored);
            }
        } catch (...) {
            log_stderr("master", "coordinator", "WARN", "shared_query_cleanup_unconfirmed",
                "SQL materialization cleanup could not finish");
        }
    }
    impl_->producers.clear();
    impl_->predecessor.reset();
    impl_->cleanup.clear();
}

struct NetworkCoordinator::Impl {
    std::shared_ptr<QueryMaterializationScope> materializations;
    std::shared_ptr<const ExecutionPlanSnapshot> execution_definition;
    ExecutionPreparationFactory preparation_factory;
    SchedulingHooks scheduling;
    std::shared_ptr<TaskSchedulerQuery> task_scheduler;
    std::shared_ptr<TaskSchedulerImpl> scheduler_owner;
    std::shared_ptr<Diagnostics> diagnostics=std::make_shared<Diagnostics>();
    std::shared_ptr<StageOutputTracker> outputs;
    std::shared_ptr<const NativeJobCompilation> native_job_compilation;
    std::unique_ptr<NativeJobExecution> native_job;
    std::unique_ptr<DAGScheduler> dag_graph;
    std::exception_ptr execution_error;
    std::unique_ptr<AdaptiveMaterializationObserver> materialization_observer;
    ObservedMaterialization observed_materialization;
    std::shared_ptr<const AdaptiveControllerContext> adaptive_controller;
    ShuffleMetadataRegistry shuffle_metadata;
    fs::path job;
    std::string query = query_token();
    NetworkOptions options;
    std::function<bool(const ValidatedAdaptivePlan &)> graph_install_abort_check;
    std::shared_ptr<const AdaptivePhysicalPlan> physical_plan;
    bool used = false;
    std::atomic<bool> cancelled{false};
    CancellationSource result_cancellation;
    std::shared_ptr<SchedulingSignal> execution_changes = std::make_shared<SchedulingSignal>();
    SchedulingMutex<std::mutex> terminal_mutex;
    BasicDispatchFence<SchedulingMutex<std::mutex>> dispatch_fence{terminal_mutex};
    bool terminal = false, table_handoff_published = false;
    bool table_mode = false, local_execution_drained = false;
    bool remote_result = false, remote_result_published = false, sealed_empty_result = false;
    FileFingerprint remote_result_receipt{}, local_result_receipt{};
    std::vector<RemoteResultFile> remote_result_files;
    std::mutex capability_mutex;
    std::map<std::pair<std::string,std::string>,uint32_t> result_capabilities;
    std::vector<ResultManifest> table_outputs;

    std::shared_ptr<DuckDBExecutor> final_executor;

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

    void check_cancelled() const {
        if (cancelled.load()) throw Cancelled();
    }

    bool request_cancel(bool before_table_commit = false) {
        std::unique_lock<SchedulingMutex<std::mutex>> lock(terminal_mutex);
        if (cancelled.load()) { dispatch_fence.close_and_wait(lock); return true; }
        if (terminal) {
            const bool accepted = before_table_commit && table_handoff_published;
            if (accepted) dispatch_fence.close_and_wait(lock);
            return accepted;
        }
        cancelled.store(true);
        result_cancellation.cancel();
        execution_changes->notify();
        if (final_executor) final_executor->request_stop();
        dispatch_fence.close_and_wait(lock);
        return true;
    }

    AsyncLogFile history;
    Impl(fs::path directory, NetworkOptions settings, SchedulingHooks hooks, std::shared_ptr<TaskSchedulerImpl> scheduler,
        fs::path diagnostic_spool, AsyncLogFile query_history, std::shared_ptr<QueryMaterializationScope> shared)
        : materializations(std::move(shared)), scheduling(std::move(hooks)), scheduler_owner(std::move(scheduler)), job(fs::absolute(directory).lexically_normal()),
          options(settings), history(std::move(query_history)) {
        if (materializations) {
            check(!materializations->impl_->closed && !materializations->impl_->active,
                "SQL materialization scope is closed or has an active Job");
            query = materializations->impl_->query;
        }
        check(bool(scheduler_owner), "master scheduler owner required");
        check(scheduling.discover && (scheduling.reserve && scheduling.release && scheduling.valid && scheduling.accept && scheduling.finish_query), "incomplete scheduling hooks");
        check(options.max_attempts > 0 && options.max_attempts <= 1000 &&
              options.rpc_timeout_ms > 0 && options.rpc_timeout_ms <= 60000 &&
              options.task_timeout_ms >= 0 && options.task_timeout_ms <= 3600000 &&
              options.admission_timeout_ms >= 0 && options.admission_timeout_ms <= 3600000 &&
              options.result_retention_concurrency>=1 && options.result_retention_concurrency<=4, "invalid workers/retry/timeout settings");
        fs::create_directories(job.parent_path());
        check(fs::create_directory(job), "job directory already exists");
        auto log_directory=job;
        if(!diagnostic_spool.empty()) {
            const auto owned=fs::absolute(diagnostic_spool)/(materializations ? query + "-" + job.filename().string() : query);
            try {
                fs::create_directories(owned);
                for(const auto *name:{"events.log"}) {
                    std::ofstream initial(owned/name);initial.close();
                    check(bool(initial),"cannot create diagnostic spool file");
                    fs::create_hard_link(owned/name,job/name);
                }
                log_directory=owned;diagnostics->owned_directory=owned;
            }catch(...) {note_log_capture_failure();std::error_code ignored;fs::remove_all(owned,ignored);}
        }
        diagnostics->events=AsyncLogFile(log_directory/"events.log",32768);

        terminal_mutex.set_wake([signal=execution_changes] { signal->notify(); });
        NetworkSchedulingCallbacks callbacks;
        callbacks.subscribe_execution = [signal=execution_changes](std::function<void()> wake) { return signal->subscribe(std::move(wake)); };
        callbacks.check_cancelled = [this] { check_cancelled(); };
        callbacks.submit_fenced = [this](const std::function<void()> &submit) {
            dispatch_fence.run(submit, [this] { check_cancelled(); });
        };
        callbacks.acquire_dispatch = [this] {
            return dispatch_fence.try_acquire([this] { check_cancelled(); });
        };
        callbacks.select_fenced = [this](const std::function<void()> &select) {
            std::unique_lock<SchedulingMutex<std::mutex>> lock(terminal_mutex, std::try_to_lock);
            if (!lock) return false;
            check_cancelled();
            select();
            return true;
        };
        callbacks.validate_worker = [this](const RemoteTask &,const SchedulingWorker &worker) {
            check_cancelled();
            if(lifecycle)lifecycle->before_dispatch(worker);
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
        // Preparation owns only request-local values and immutable Stage data;
        // Worker capability checks run after binding the selected registration.
        // DAG/output/Attempt transitions remain on the control thread.
        callbacks.admit_attempt = [this](const RemoteTask &request, const SchedulingWorker &worker,
                                         const std::optional<SchedulingWorker> &previous) {
            if (table_attempt && request.spec.table_output)
                table_attempt(request.spec,worker,nullptr,previous,options.rpc_timeout_ms,
                              CancellationContext{}.with(result_cancellation.token()));
        };
        callbacks.prepare_task = [](RemoteTask request) { return make_remote_task_snapshot(std::move(request)); };
        if(options.task_result_metadata)callbacks.read_task_result=[this](const RemoteTask &request,const SchedulingWorker &worker,
            const CancellationContext &cancelled) {
            auto result=NetworkClient(worker.endpoint,std::max(3000,options.rpc_timeout_ms))
                .fetch_task_result(worker.incarnation,request.spec.identity,cancelled);
            if (!result.use_legacy) {
                master_detail::observe_table_result(table_attempt,request,worker,*result.result,
                    std::max(3000,options.rpc_timeout_ms),cancelled.with(result_cancellation.token()));
            }
            return result;
        };
        callbacks.read_result = [this](const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result) {
            master_detail::observe_table_result(table_attempt,request,worker,result,std::max(3000,options.rpc_timeout_ms),
                CancellationContext{}.with(result_cancellation.token()));
            return NetworkClient(worker.endpoint, std::max(3000, options.rpc_timeout_ms)).output_hashes(worker.incarnation, result);
        };
        callbacks.confirm_result = [this](const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result,
            const std::vector<std::string> &hashes) {
            auto output = select_output(request, worker, result);
            output.sha256 = hashes;
            auto selected = std::make_shared<Selected>(
                OutputTracker::prepare_selected(request.spec, std::move(output)));
            PreparedTaskResult prepared;
            if (!result.metrics.empty()) {
                if (!native_job) throw std::logic_error("Task metrics require the original native Job adapter");
                auto local = result;
                std::vector<fs::path> temporary_metrics;
                struct CleanupMetrics {
                    std::vector<fs::path> &paths;
                    ~CleanupMetrics() {
                        for (const auto &path : paths) { std::error_code error; fs::remove(path, error); }
                        for (const auto &path : paths) {
                            std::error_code error;
                            fs::remove(path.parent_path(), error); // Only an empty, Task-owned directory.
                            fs::remove(path.parent_path().parent_path(), error);
                        }
                    }
                } cleanup{temporary_metrics};
                for (size_t i = 0; i < local.metrics.size(); ++i) {
                    auto &metric = local.metrics[i]; if (metric.path.empty()) continue;
                    const auto key = remote_task_key(result.identity) + "-metric-" + std::to_string(i);
                    if (metric.path != fs::path("/objects") / key) throw std::logic_error("foreign Task metric object key");
                    auto path = job / "metric-input" / remote_task_key(result.identity) / (std::to_string(i) + ".parquet");
                    fs::create_directories(path.parent_path()); temporary_metrics.push_back(path);
                    NetworkClient(worker.endpoint, std::max(3000, options.rpc_timeout_ms)).download(key, metric.bytes, path,
                        [this] { check_cancelled(); });
                    const auto actual = fingerprint_local_file(path, [this] { check_cancelled(); });
                    if (actual.bytes != metric.bytes || actual.sha256 != metric.sha256) throw std::logic_error("Task metric state fingerprint differs");
                    metric.path = std::move(path);
                }
                prepared.before_selected = native_job->prepare_task_metrics(request.spec, local);
            }

            if (selected->has_compact_empty_buckets()) prepared.compact_receipt = selected->local;
            prepared.selected = [this, selected] {
                outputs->selected(std::move(*selected));
            };
            return prepared;
        };
        callbacks.event = [this](const RemoteAttempt &attempt) { record(attempt); };
        task_scheduler = scheduler_owner->create_query(query, options, scheduling, std::move(callbacks), {},
            materializations ? materializations->impl_->predecessor : nullptr);
        try {
            task_scheduler->initialize();
            if (materializations) {
                materializations->impl_->predecessor = task_scheduler;
                materializations->impl_->active = true;
            }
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
        if (native_job) native_job->close(execution_error);
        dag_graph.reset();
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
        const bool terminal = state=="selected" || state=="failed" || state=="lost" || state=="fetch_failed" ||
            state=="cancelled" || state=="abandoned" || state=="invalid_result";
        if(clock.started && !clock.finished_ms && terminal) {
            clock.duration_ns=elapsed(*clock.started);clock.finished_ms=wall_ms();
        }
        LogRecord record("master", "coordinator", "INFO", "attempt_state");
        record.context(attempt_context(attempt)).field("state",state).field("message",detail)
            .field("job_id", job.filename().string());
        if(attempt.failure) {
            const auto &failure=*attempt.failure;
            record.field("failure_category",task_failure_category_name(failure.category));
            if(failure.input)record.field("failed_input",uint64_t(*failure.input));
            if(failure.engine) {
                const auto &engine=*failure.engine;
                record.field("engine",engine.engine).field("engine_version",engine.version)
                    .field("engine_phase",engine_error_phase_name(engine.phase));
                if(engine.code)record.field("engine_error_code",uint64_t(*engine.code));
            }
        }
        log_task_field(record,attempt.identity);
        if(clock.started)record.field("started_ms", clock.started_ms);
        if(clock.finished_ms)record.field("finished_ms", clock.finished_ms).field("duration_ns", clock.duration_ns);
        const auto message=log_message(std::move(record));
        diagnostics->events.append(message);
        if(terminal || state=="invalidated") history.append(message);
    });}

    void validate_output_candidate(const RemoteTask &request, const ResultManifest &result) const {
        check_cancelled();
        master_detail::validate_result_locations(request.spec,result);
    }
    Selected select_output(const RemoteTask &request, const SchedulingWorker &worker, const ResultManifest &result) {
        validate_output_candidate(request, result);
        Selected selected{result, {}, worker, {}};
        for (const auto &file : result.outputs) {
            selected.sources.push_back({worker.endpoint, file.path.filename().string(), file.bytes,
                {}, "", InputOrigin::ExchangeOutput, file.parquet_parts, file.format});
        }
        return selected;
    }

    fs::path execute(const ExecutionPlan &original_plan, std::shared_ptr<const ExecutionPlanSnapshot> definition) {

        check_cancelled();
        check(!used, "coordinator instances run one query only");
        check(!definition || definition->query() == query,"execution definition belongs to another query");
        auto active_plan = definition ? std::move(definition) : make_plan_snapshot(original_plan, query);
        execution_definition = active_plan;
        check(active_plan->plan().historical_stages.empty(),"initial execution cannot claim an AQE historical Stage domain");
        const auto plan = [&]() -> const ExecutionPlan & { return active_plan->plan(); };
        const auto policy_plan = physical_plan;
        const auto *shuffle_policy = policy_plan && policy_plan->shuffle_read_policy
            ? &*policy_plan->shuffle_read_policy : nullptr;
        if (shuffle_policy) {
            // This is mandatory definition/permission validation even when an
            // optional AQE switch is off. Never compare this original domain
            // again against a legitimately installed runtime revision.
            validate_adaptive_shuffle_read_policy(plan(), *shuffle_policy);
            check(policy_plan->regions.empty(), "adaptive read policy cannot enable Join replanning capabilities");
        }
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

        used = true;
        const auto &original_sha256 = [&]() -> const std::string & { StartupTrace timing("master","execution.initial_digest");
            return active_plan->sha256(); }();

        outputs = [&] { StartupTrace timing("master","execution.output_tracker");
            return std::make_shared<StageOutputTracker>(active_plan, query,
            original_sha256, job, scheduling.request_id, scheduling.master_session); }();
        if (policy_plan && policy_plan->materialization_observer) {
            materialization_observer = policy_plan->materialization_observer(active_plan, adaptive_controller);
            check(bool(materialization_observer), "null adaptive materialization observer");
        }
        if (materializations && native_job_compilation && native_job_compilation->source_context &&
                !(materialization_observer && materialization_observer->source_controls_replanning())) {
            const auto same_definition = [&](const ExecutionPlan &previous, uint32_t id) {
                if (!plan_comparison_detail::Comparison::sequence(plan().snapshots, previous.snapshots)) return false;
                std::set<uint32_t> seen;
                const auto same = [&](const auto &self, uint32_t stage) -> bool {
                    if (!seen.insert(stage).second) return true;
                    const auto find = [stage](const ExecutionPlan &value) -> const PlanStage * {
                        for (const auto &item : value.stages) if (item.id == stage) return &item;
                        return nullptr;
                    };
                    const auto *left = find(plan()), *right = find(previous);
                    if (!left || !right || is_table_output(*left) ||
                            !plan_comparison_detail::Comparison::same(*left, *right)) return false;
                    for (const auto &task : left->tasks) for (const auto &input : task.inputs)
                        if (input.producer && !self(self, input.producer->stage_id)) return false;
                    return true;
                };
                return same(same, id);
            };
            std::set<uint32_t> imported;
            for (const auto &stage : native_job_compilation->stages) {
                if (!stage.shuffle_id || stage.broadcast || !stage.provenance ||
                        stage.execution_stage == plan().result_stage || imported.count(stage.execution_stage) ||
                        stage.provenance->determinism == rdd::DeterministicLevel::INDETERMINATE) continue;
                for (const auto &previous : materializations->impl_->producers) {
                    if (previous.compilation->source_context != native_job_compilation->source_context ||
                            stage.execution_stage == previous.plan->plan().result_stage ||
                            !same_definition(previous.plan->plan(), stage.execution_stage)) continue;
                    const bool same_sources = std::all_of(native_job_compilation->stages.begin(), native_job_compilation->stages.end(),
                        [&](const auto &current) {
                            if (current.execution_stage != stage.execution_stage) return true;
                            return current.shuffle_id && !current.broadcast && current.provenance &&
                                current.provenance->determinism != rdd::DeterministicLevel::INDETERMINATE &&
                                std::any_of(previous.compilation->stages.begin(), previous.compilation->stages.end(),
                                    [&](const auto &source) {
                                        return source.execution_stage == current.execution_stage && source.shuffle_id == current.shuffle_id &&
                                            source.output_port == current.output_port && source.exchange == current.exchange &&
                                            !source.broadcast && source.provenance &&
                                            source.provenance->rdd_id == current.provenance->rdd_id;
                                    });
                        });
                    if (!same_sources || !previous.outputs->ready(stage.execution_stage)) continue;
                    // Every source mapped to this execution Stage must be a
                    // Shuffle map. Broadcast/result completion has its own contract.
                    outputs->borrow_stage(stage.execution_stage, previous.outputs);
                    imported.insert(stage.execution_stage);
                    capture_log([&] { history.append(LogRecord("master", "coordinator", "INFO", "shuffle_stage_borrowed")
                        .context(query_context()).field("stage_id", uint64_t(stage.execution_stage))
                        .field("job_directory", job.filename().string())); });
                    break;
                }
            }
        }
        auto find_stage = [&](uint32_t id) -> const PlanStage & {
            const auto found = std::find_if(plan().stages.begin(), plan().stages.end(), [&](const auto &item) { return item.id == id; });
            check(found != plan().stages.end(), "lineage stage missing"); return *found;
        };
        auto preparation=preparation_factory && !table_mode?preparation_factory():nullptr;
        const auto preparation_plan=active_plan;
        const SelectedDomainReader selected_domain=[&](uint32_t id,uint32_t port)->std::optional<ScanKeyDomain> {
            if(!outputs->ready(id) || !outputs->materialization(id))return {};
            const auto &stage=find_stage(id);
            if(stage.tasks.size()>64)return {};
            ScanKeyDomain domain;domain.schema=stage_output_schema(stage,port);
            uint64_t bytes=0;
            for(const auto &task:stage.tasks) {
                const auto *selected=outputs->find(id,task.id);
                if(!selected)return {};
                const auto append = [&](size_t i) {
                    const auto &output = selected->local.outputs[i];
                    if (output.format != ShuffleFormat::Parquet || !output.parquet_parts.empty() ||
                        domain.blocks.size() >= 64 || output.bytes > 1024 * 1024 - bytes) return false;
                    bytes += output.bytes;
                    const bool empty = !output.rows && !output.bytes;
                    domain.blocks.push_back({selected->local.identity, selected->worker.incarnation, port, output.partition,
                        empty ? RemoteFile{} : selected->sources.at(i), selected->sha256.at(i), empty});
                    return true;
                };
                const auto *empty = selected->empty_buckets();
                if (empty && empty->ports().count(port)) {
                    const auto buckets = empty->ports().at(port).buckets;
                    if (buckets > 64 - domain.blocks.size()) return {};
                    static const auto empty_digest = fingerprint_bytes("").sha256;
                    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
                        if (empty->contains(port, bucket))
                            domain.blocks.push_back({selected->local.identity, selected->worker.incarnation, port,
                                bucket, {}, empty_digest, true});
                        else if (!append(selected->output_index(port, bucket))) return {};
                    }
                } else {
                    for (size_t i = 0; i < selected->local.outputs.size(); ++i)
                        if (selected->local.outputs[i].port == port && !append(i)) return {};
                }
            }
            if(domain.blocks.empty())return {};
            return domain;
        };
        std::set<uint32_t> versioned_scan_producers;
        auto broadcast_budget=std::make_shared<master_detail::BroadcastDescriptionBudget>();
        std::map<std::pair<uint32_t,uint32_t>, std::shared_ptr<const StageTaskBase>> task_bases;
        const auto compatible_partition_revision=[&](uint32_t stage_id,const PartitionScanInput &scan)->bool {
            if(active_plan==preparation_plan)return true;
            if(!scan.domain || scan.domain->blocks.empty())return false;
            const auto find=[&](const ExecutionPlan &plan,uint32_t id)->const PlanStage * {
                const auto it=std::find_if(plan.stages.begin(),plan.stages.end(),
                    [&](const auto &stage){return stage.id==id;});
                return it==plan.stages.end()?nullptr:&*it;
            };
            const auto *old_target=find(preparation_plan->plan(),stage_id);
            const auto *new_target=find(active_plan->plan(),stage_id);
            const auto *old_build=find(preparation_plan->plan(),scan.producer_stage);
            const auto *new_build=find(active_plan->plan(),scan.producer_stage);
            const auto &old_snapshots=preparation_plan->plan().snapshots;
            const auto &new_snapshots=active_plan->plan().snapshots;
            const bool same_snapshots=old_snapshots.size()==new_snapshots.size() &&
                std::equal(old_snapshots.begin(),old_snapshots.end(),new_snapshots.begin(),
                    [](const auto &a,const auto &b) {
                        return a.table_id==b.table_id && a.catalog_revision==b.catalog_revision &&
                            a.metadata_uri==b.metadata_uri && a.snapshot_id==b.snapshot_id;
                    });
            if(!same_snapshots || !old_target || !new_target || !old_build || !new_build ||
                !old_target->native_fragment || !new_target->native_fragment ||
                !old_build->native_fragment || !new_build->native_fragment ||
                !same_native_task_fragment(*old_target->native_fragment,*new_target->native_fragment) ||
                !same_native_task_fragment(*old_build->native_fragment,*new_build->native_fragment) ||
                old_target->native_variants.size()!=new_target->native_variants.size() ||
                old_build->native_variants.size()!=new_build->native_variants.size() ||
                stage_output_schema(*old_build,scan.domain->blocks.front().port)!=
                    stage_output_schema(*new_build,scan.domain->blocks.front().port))return false;
            for(size_t i=0;i<old_target->native_variants.size();++i)
                if(!same_native_task_fragment(old_target->native_variants[i],new_target->native_variants[i]))return false;
            for(size_t i=0;i<old_build->native_variants.size();++i)
                if(!same_native_task_fragment(old_build->native_variants[i],new_build->native_variants[i]))return false;
            const auto source_files=[&](const PlanStage &stage) {
                std::multiset<std::string> files;
                for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)
                    if(port.kind==PartitionReadKind::Source && port.port==scan.domain->target_port)
                        for(auto index:port.inputs)files.insert(task.inputs.at(index).uri);
                return files;
            };
            if(source_files(*old_target).empty() || source_files(*old_target)!=source_files(*new_target))return false;
            const auto producer_port=scan.domain->blocks.front().port;
            return std::all_of(new_target->tasks.begin(),new_target->tasks.end(),[&](const auto &task) {
                return consumes_complete_broadcast(task,*new_build,producer_port,scan.exchange);
            });
        };
        auto make_request_factory = [&](const PlanStage &planned) -> std::function<RemoteTask(const TaskIdentity &)> {
            std::map<uint32_t, std::shared_ptr<const StageTaskBase>> bases;
            std::map<uint32_t, const PlanTask *> tasks;
            for (const auto &task : planned.tasks) {
                auto &base = task_bases[{planned.id, task.native_variant}];
                if (!base) base = active_plan->task_base(planned.id,task.native_variant);
                bases.emplace(task.native_variant, base);
                tasks.emplace(task.id, &task);
            }
            auto scan_keys=preparation && active_plan==preparation_plan?preparation->scan_inputs(planned.id,selected_domain):std::vector<ScanKeyDomain>{};
            std::vector<std::pair<uint32_t,std::set<std::string>>> partition_files;
            if (preparation) {
                for (const auto &scan : preparation->partition_inputs(planned.id,selected_domain)) {
                    if (!scan.domain || !compatible_partition_revision(planned.id,scan)) continue;
                    versioned_scan_producers.insert(scan.producer_stage);
                    const auto keys = read_partition_keys(*scan.domain);
                    if (!keys) continue;
                    check_cancelled();
                    auto excluded = scan.files.exclude(*keys);
                    check_cancelled();
                    partition_files.emplace_back(scan.domain->target_port,std::move(excluded));
                }
            }
            auto selected_inputs = outputs->inputs(planned.id);
            std::map<std::pair<uint32_t,uint32_t>,std::shared_ptr<const ShuffleMetadataRegistry::View>> shared_views;
            PlanShuffleDomains domains(active_plan->plan());
            for (const auto &task : planned.tasks) for (const auto &input : task.inputs) if (input.shuffle && input.shuffle->map_begin != input.shuffle->map_end) {
                check(options.shuffle_metadata_endpoint.port,"shared Shuffle metadata endpoint unavailable");
                const auto &domain = domains.check(input);
                const auto key = std::make_pair(domain.stage,domain.port);
                if (!shared_views.count(key)) shared_views.emplace(key,shuffle_metadata.publish(query,domain,selected_inputs));
            }
            return [snapshot = active_plan, bases = std::move(bases), shared_views = std::move(shared_views), tracker = options.shuffle_metadata_endpoint, scan_keys=std::move(scan_keys),
                    partition_files = std::move(partition_files), tasks = std::move(tasks), master_session = scheduling.master_session,
                    common=std::make_shared<master_detail::StageBroadcastDescriptions>(broadcast_budget,outputs->inputs(planned.id)),
                    cancellation=result_cancellation.token(),
                    reuse=!std::any_of(planned.tasks.begin(),planned.tasks.end(),[](const auto &task) { return std::any_of(task.inputs.begin(),task.inputs.end(),[](const auto &input) { return bool(input.shuffle); }); }) && options.broadcast_metadata_reuse && options.task_definition_reuse](const TaskIdentity &identity) {
                const auto check_active=[&] { if(cancellation.cancelled()) throw Cancelled(); };
                check_active();
                check(snapshot && identity.query_id == snapshot->query(), "task factory query mismatch");

                const auto &task = *tasks.at(identity.task_id);
                RemoteTask request;
                request.spec = bases.at(task.native_variant)->bind(task, identity, "/network/output");
                if (!shared_views.empty()) request.shuffle_snapshot_hold = std::make_shared<const decltype(shared_views)>(shared_views);
                request.scan_keys=scan_keys;
                if(identity.stage_id==snapshot->plan().result_stage && !request.spec.table_output)
                    request.spec.result_port=snapshot->plan().result_port;
                request.spec.sparse_shuffle=identity.stage_id!=snapshot->plan().result_stage &&
                    std::any_of(request.spec.output_ports.begin(),request.spec.output_ports.end(),[](const auto &port) {
                        return partitioned_output(port.layout) && port.buckets>1;
                    });
                const auto &inputs=common->inputs();
                auto *entry=reuse?common->prepare(task,request.spec):nullptr;
                const auto description=entry?entry->description:nullptr;
                request.spec.inputs.clear();
                std::set<uint32_t> pruned_inputs;
                for (const auto &selection : partition_files) {
                    const auto port = std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &value) {
                        return value.kind == PartitionReadKind::Source && value.port == selection.first;
                    });
                    if (port == task.input_ports.end()) continue;
                    for (const auto index : port->inputs) {
                        const auto &input = task.inputs.at(index);
                        if (selection.second.count(input.uri)) pruned_inputs.insert(index);
                    }
                }
                for (const auto &input : task.inputs) {
                    check_active();
                    if (pruned_inputs.count(request.spec.inputs.size())) {
                        // Keep the split slot typed and preserve producer and
                        // broadcast input indices in the immutable Task base.
                        request.spec.inputs.push_back({{},0,{},true});
                        request.spec.inputs.back().parquet_read_schema = input.parquet_read_schema;
                        request.files.push_back({});
                        continue;
                    }
                    if(description && description->covers(static_cast<uint32_t>(request.files.size()))) {
                        request.spec.inputs.push_back({});request.files.push_back({});continue;
                    }
                    if (input.shuffle && input.shuffle->map_begin == input.shuffle->map_end) {
                        request.spec.inputs.push_back({{},0,{},true}); request.files.push_back({});
                        continue;
                    }
                    if (input.shuffle) {
                        const auto &ref = *input.producer;
                        const auto &read = *input.shuffle;
                        const auto &view = *shared_views.at({ref.stage_id,ref.port});
                        request.shuffle_reads.push_back({static_cast<uint32_t>(request.spec.inputs.size()),tracker,view.token,
                            ref.stage_id,ref.port,view.domain.exchange,read.map_begin,read.map_end,ref.partition,read.bucket_end,
                            std::any_of(task.input_ports.begin(),task.input_ports.end(),[&](const auto &port) {
                                return (port.kind==PartitionReadKind::Broadcast || port.kind==PartitionReadKind::PartitionPairs) &&
                                    std::find(port.inputs.begin(),port.inputs.end(),request.spec.inputs.size())!=port.inputs.end();
                            })});
                        request.spec.inputs.push_back({{},0,{},true}); request.files.push_back({});
                        continue;
                    }

                    if (!input.uri.empty() || input.empty) {
                        request.spec.inputs.push_back({{}, 0, input.uri, input.empty});
                        request.spec.inputs.back().range = input.range;
                        request.spec.inputs.back().parquet_read_schema=input.parquet_read_schema;
                        request.files.push_back({}); continue;
                    }
                    RemoteFile file;
                    check(input.producer.has_value(), "input requires Worker-readable storage or selected producer");
                    {
                        std::string sha256;
                        const auto &ref = *input.producer;
                        const auto &selected = *inputs.at({ref.stage_id, ref.task_id});
                        if (selected.is_compact_empty(ref.port, ref.partition)) {
                            request.spec.inputs.push_back({{},0,{},true});request.files.push_back({});continue;
                        }
                        const auto offset = selected.output_index(ref.port,ref.partition);
                        const auto &output=selected.local.outputs.at(offset);
                        if(!output.rows && !output.bytes) {
                            check(selected.sha256.at(offset)==fingerprint_bytes("").sha256,"empty Shuffle proof mismatch");
                            request.spec.inputs.push_back({{},0,{},true});request.files.push_back({});continue;
                        }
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
                        request.spec.inputs.back().parquet_read_schema=input.parquet_read_schema;
                    request.files.push_back(std::move(file));
                }
                if(description) apply_shared_broadcast_description(request,description);
                for(const auto &port:task.input_ports) {
                    if(description) break;
                    check_active();
                    if(port.kind!=PartitionReadKind::Broadcast && port.kind!=PartitionReadKind::PartitionPairs)continue;
                    if (std::any_of(port.inputs.begin(),port.inputs.end(),[&](auto index) { return bool(task.inputs.at(index).shuffle); })) continue;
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
                        check_active();
                        const auto &input=task.inputs.at(index);
                        if(request.spec.inputs.at(index).empty && !input.producer)continue;
                        check(input.producer.has_value(),"broadcast requires selected output");
                        const auto &ref=*input.producer;
                        const auto &selected=*inputs.at({ref.stage_id,ref.task_id});
                        auto &proofs=request.spec.inputs.at(index).empty?object.empty_blocks:object.blocks;
                        proofs.push_back({index,selected.local.identity,selected.worker.incarnation,ref.port,ref.partition});
                        identity_key << ' ' << ref.stage_id << ' ' << ref.port;
                    }
                    object.id=fingerprint_bytes(identity_key.str()).sha256;
                    object.version=broadcast_version(request,object);
                    request.broadcasts.push_back(std::move(object));
                }
                request.broadcast_metadata_eligible=!request.broadcasts.empty() &&
                    std::none_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::PartitionPairs;});
                check_active();
                if(entry && !description && !entry->attempted) common->publish(*entry,request);
                check_active();
                return request;
            };
        };
        if (native_job_compilation) {
            check(!table_mode, "native Result Job cannot own a table handoff");
            native_job = std::make_unique<NativeJobExecution>(native_job_compilation, active_plan, outputs, history);
        }
        dag_graph = [&] { StartupTrace timing("master","execution.dag_create");
            return std::make_unique<DAGScheduler>(active_plan, *outputs, history, job.filename().string()); }();
        auto &dag = *dag_graph;
        DAGScheduler::Callbacks dag_callbacks;
        if (native_job) dag_callbacks.reused = [&](uint32_t stage) {
            native_job->stage_reused(active_plan, stage);
        };
        if (native_job) dag_callbacks.before_begin = [&](const PlanStage &stage, uint64_t round, const auto &missing) {
            native_job->before_begin(active_plan, stage.id, round, missing);
        };
        if (native_job) dag_callbacks.committed = [&](uint32_t stage, uint64_t round) {
            native_job->stage_completed(stage, round);
        };
        if (materialization_observer) dag_callbacks.completed = [&](uint32_t stage) {
            auto current = outputs->materialization_snapshot(stage);
            materialization_observer->completed(stage, current);
            if (observed_materialization) observed_materialization(*materialization_observer, current);
        };
        if (materialization_observer) {
            dag_callbacks.invalidated = [&](const TaskIdentity &identity, const std::string &reason) {
                materialization_observer->invalidated(identity, reason);
            };
        }
        if(preparation)dag_callbacks.optional_preparation=[&](uint32_t stage) {
            return active_plan==preparation_plan?preparation->before_stage(stage,selected_domain):std::optional<OptionalPreparation::Time>{};
        };
        // The decision owner is fixed once for this execution, never toggled
        // between source and native selection as individual Stages advance.
        const bool source_controls_replanning = materialization_observer && materialization_observer->source_controls_replanning();
        std::set<uint32_t> checked_stages;
        std::optional<AdaptivePlanState> adaptive_state;
        const auto admit_adaptive_candidate = [&](const AdaptivePlanRevision &candidate, auto &candidate_bases,
                auto &admitted_computations) {
                    check_cancelled();
                    for(const auto stage_id:candidate.revised_stages) {
                        const auto revised=std::find_if(candidate.plan().stages.begin(),candidate.plan().stages.end(),
                            [&](const auto &stage){return stage.id==stage_id;});
                        check(revised!=candidate.plan().stages.end(),"adaptive revised stage missing");
                        const auto previous=std::find_if(plan().stages.begin(),plan().stages.end(),
                            [&](const auto &stage){return stage.id==stage_id;});
                        for(const auto &task:revised->tasks) {
                            auto &base=candidate_bases[{revised->id,task.native_variant}];
                            // Task domains change independently of computation. Reuse
                            // only an exactly identical fragment and table action.
                            const bool same_computation=previous!=plan().stages.end() &&
                                task.native_variant<=previous->native_variants.size() &&
                                same_native_task_fragment(plan_native_fragment(*revised,task),plan_native_fragment(*previous,task)) &&
                                bool(revised->table_output)==bool(previous->table_output) &&
                                (!revised->table_output || (revised->table_output->port==previous->table_output->port &&
                                    revised->table_output->schema==previous->table_output->schema &&
                                    revised->table_output->destination==previous->table_output->destination &&
                                    revised->table_output->identity_partition_source==previous->table_output->identity_partition_source &&
                                    revised->table_output->upload_registry==previous->table_output->upload_registry &&
                                    revised->table_output->count_matched_rows==previous->table_output->count_matched_rows));
                            if(admitted_computations.insert({revised->id,task.native_variant}).second && (!base || !same_computation)) {
                                base=candidate.snapshot->task_base(revised->id,task.native_variant);
                            }
                            const auto spec=base->bind(task,{query,revised->id,task.id,0},"/network/output");
                            if(!task_scheduler->supports_task_locked(spec))return false;
                        }
                    }
                    return true;
        };
        const auto install_adaptive_candidate = [&](AdaptivePlanState::PreparedRevision prepared, auto &candidate_bases,
                const AdaptivePlanState::CurrentMaterialization &current_sources,
                std::shared_ptr<const NativeJobCompilation> compilation = {}) {
            std::optional<NativeJobExecution::PlanInstallation> job_installation;
            check(!prepared.revision().native_job || bool(native_job), "adaptive candidate has no original native Job owner");
            if (!compilation) compilation=prepared.revision().native_job;
            else check(!prepared.revision().native_job || compilation==prepared.revision().native_job,
                "adaptive candidate has conflicting native compilation witnesses");
            if (native_job) job_installation.emplace(native_job->prepare_plan(prepared.proof(), std::move(compilation)));
            try {
                adaptive_state->commit_revision(std::move(prepared), [&](const auto &installation) {
                    const auto &decision = installation.revision();
                    auto next_plan = decision.snapshot;
                    const auto install_outputs = [&] {
                        if (installation.proof().graph_replacement()) {
                            const bool abort = graph_install_abort_check && graph_install_abort_check(installation.proof());
                            check_cancelled();
                            if (abort) throw AbortBeforeGraphWrite{};
                            outputs->replace_unstarted_graph(installation.proof(), decision.revised_stages);
                        } else outputs->replace_unstarted_tasks(next_plan->plan(), decision.revised_stages, &installation.proof());
                        if (job_installation) native_job->install_plan(std::move(*job_installation));
                    };
                    if (installation.proof().graph_replacement()) {
                        dag.replace_unstarted_graph(installation.proof(), decision.revised_stages, install_outputs);
                        checked_stages.clear();
                        for (auto it=candidate_bases.begin();it!=candidate_bases.end();) {
                            if(std::find(decision.retired_stages.begin(),decision.retired_stages.end(),it->first.first)!=decision.retired_stages.end())
                                it=candidate_bases.erase(it);
                            else ++it;
                        }
                    } else dag.replace_unstarted_tasks(next_plan, decision.revised_stages, install_outputs);
                    for (auto stage : decision.revised_stages) checked_stages.erase(stage);
                    for (auto stage : decision.retired_stages) checked_stages.erase(stage);
                    active_plan.swap(next_plan);
                    task_bases.swap(candidate_bases);
                }, current_sources);
            } catch (const AbortBeforeGraphWrite &) {
                return false;
            }
            return true;
        };
        dag_callbacks.prepare = [&](uint32_t id) {
            if(!options.aqe_enabled){return;}
            if (table_mode) return;
            if (source_controls_replanning) {
                if (!checked_stages.insert(id).second) return;
                uint32_t parallelism;
                { auto lock = task_scheduler->lock_state(); parallelism = task_scheduler->default_parallelism_locked(); }
                for (size_t turn = 0; turn < 64; ++turn) {
                    const auto base = active_plan;
                    auto candidate = materialization_observer->prepare_source_revision(base, id, parallelism);
                    check(active_plan == base, "source controller changed installed EP during candidate preparation");
                    if (!candidate) return; // This query never falls through to native rule selection.
                    check(candidate->decision.rule == AdaptiveRule::SourceReplan || candidate->decision.consumer_stage == id,
                        "source read candidate targets a foreign consumer Stage");
                    const auto consumer = candidate->decision.consumer_stage;
                    if (!adaptive_state) adaptive_state.emplace(base);
                    const AdaptivePlanState::CurrentMaterialization selected = [&](uint32_t producer) {
                        return outputs->materialization_snapshot(producer);
                    };
                    auto candidate_bases = task_bases;
                    for (auto it=candidate_bases.begin();it!=candidate_bases.end();) {
                        if(std::find(candidate->retired_stages.begin(),candidate->retired_stages.end(),it->first.first)!=candidate->retired_stages.end())
                            it=candidate_bases.erase(it);
                        else ++it;
                    }
                    std::set<std::pair<uint32_t,uint32_t>> admitted_computations;
                    const auto proposed = candidate->decision.snapshot;
                    const auto candidate_job = candidate->native_job;
                    const bool graph_replacement = candidate->decision.rule == AdaptiveRule::SourceReplan;
                    auto prepared = adaptive_state->prepare_source_revision(std::move(*candidate), selected,
                        [&](const AdaptivePlanRevision &revision) {
                            return admit_adaptive_candidate(revision, candidate_bases, admitted_computations) &&
                                materialization_observer->validate_source_revision(base,revision.snapshot);
                        });
                    const auto tasks_before = find_stage(id).tasks.size();
                    const bool installed = prepared &&
                        install_adaptive_candidate(std::move(*prepared), candidate_bases, selected, candidate_job);
                    materialization_observer->finish_source_revision(base, proposed, installed);
                    check(active_plan == (installed ? proposed : base), "source outcome callback changed installed EP");
                    if (installed) capture_log([&] {
                        LogRecord record("master", "aqe", "INFO", "adaptive_source_revision");
                        record.context(query_context()).field("stage_id", id)
                            .field("graph_replacement", graph_replacement)
                            .field("plan_sha256", proposed->sha256())
                            .field("stages_after", uint64_t(proposed->plan().stages.size()))
                            .field("tasks_before", uint64_t(tasks_before))
                            .field("consumer_stage", consumer)
                            .field("tasks_after", uint64_t(find_stage(consumer).tasks.size()));
                        diagnostics->events.append(log_message(std::move(record)));
                    });
                    // A new graph restarts the original DAG traversal. For a
                    // read receipt or rejection, finish this same Stage fence
                    // before allowing the first Task to be dispatched.
                    if (installed && graph_replacement) return;
                    if (!materialization_observer->source_revision_pending(id)) return;
                }
                throw std::logic_error("source receipts did not settle the bounded Stage preparation turn");
            }
            if(shuffle_policy && (!shuffle_policy->enabled || !shuffle_policy->coalesce ||
                    !shuffle_policy->groups.count(id))){return;}
            if(table_mode){return;}
            if(!checked_stages.insert(id).second){return;}
            // Independent branches are separate AQE read groups. Each revision
            // is validated and installed against its own complete source pair.
            const auto &initial = find_stage(id);
            const bool has_shuffle_reads = !initial.shuffle_reads.empty();
            std::set<std::pair<uint32_t,uint32_t>> source_groups;
            std::map<std::pair<uint32_t,uint32_t>,uint64_t> source_bytes;
            std::map<uint32_t,const PlanTask *> initial_tasks;
            for (const auto &task : initial.tasks) initial_tasks.emplace(task.id,&task);
            for (const auto &read : initial.shuffle_reads) {
                if (read.revision || read.tasks.size() < 2) continue;
                const auto *task = initial_tasks.at(read.tasks.front());
                std::set<uint32_t> sources;
                for (const auto &input : read.inputs) {
                    const auto port = std::find_if(task->input_ports.begin(),task->input_ports.end(),[&](const auto &p){return p.port == input.port;});
                    sources.insert(task->inputs.at(port->inputs.front()).producer->stage_id);
                }
                if (!sources.empty() && sources.size() <= 2) {
                    const auto key = std::make_pair(*sources.begin(),sources.size()==2 ? *sources.rbegin() : UINT32_MAX);
                    source_groups.insert(key);
                    // Count only this read domain's selected Shuffle ports, once
                    // per partition; broadcast and unrelated output ports do not
                    // consume its parallelism budget.
                    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> counted;
                    for (auto task_id : read.tasks) {
                        const auto &task = *initial_tasks.at(task_id);
                        for (const auto &input : read.inputs) {
                            const auto &port = *std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==input.port;});
                            for (auto index : port.inputs) {
                                const auto &ref = *task.inputs.at(index).producer;
                                if (!counted.emplace(ref.stage_id,ref.port,ref.partition).second) continue;
                                const auto *materialized = outputs->materialization(ref.stage_id);
                                if (!materialized) continue; // No candidate can use an incomplete source.
                                const auto found = materialized->statistics.port_partitions.find({ref.port,ref.partition});
                                check(found!=materialized->statistics.port_partitions.end(),"missing coalesce partition statistics");
                                check(found->second.stored_bytes<=UINT64_MAX-source_bytes[key],"coalesce group size overflow");
                                source_bytes[key] += found->second.stored_bytes;
                            }
                        }
                    }
                }
            }
            if(physical_plan && physical_plan->regions.count(id) && source_groups.empty() && !initial.tasks.empty()) {
                std::set<uint32_t> sources;
                for(const auto &input:initial.tasks.front().inputs)if(input.producer)sources.insert(input.producer->stage_id);
                if(sources.size()==2)source_groups.emplace(*sources.begin(),*sources.rbegin());
            }
            uint32_t parallelism;
            {
                auto lock = task_scheduler->lock_state();
                parallelism = task_scheduler->default_parallelism_locked();
            }
            if (shuffle_policy && !shuffle_policy->parallelism_first) parallelism = 1;
            std::vector<uint64_t> group_sizes;
            for (const auto &group : source_groups) group_sizes.push_back(source_bytes[group]);
            const auto budgets = coalesce_group_parallelism(group_sizes,parallelism);
            const auto prepare_one = [&](const Materialization *read_source, const Materialization *read_secondary,
                uint32_t group_parallelism, std::optional<uint64_t> read_group_bytes) {
            const auto &sink = find_stage(id);
            if (!sink.native_fragment || sink.tasks.empty() || sink.tasks[0].inputs.empty() ||
                !sink.tasks[0].inputs[0].producer) {return;}
            const Materialization *materialized = nullptr, *secondary = nullptr;
            auto adaptive_rules = options.aqe_rules;
            if (shuffle_policy) {
                adaptive_rules.coalesce = adaptive_rules.coalesce && shuffle_policy->enabled && shuffle_policy->coalesce;
                adaptive_rules.broadcast = false;
                adaptive_rules.skew = false;
                adaptive_rules.non_equi_split = false;
                adaptive_rules.target_bytes = shuffle_policy->advisory_bytes;
                adaptive_rules.coalesce_min_bytes = shuffle_policy->minimum_bytes;
            }
            adaptive_rules.coalesce_parallelism = group_parallelism;
            if(read_source && read_secondary && physical_plan && physical_plan->regions.count(id)) {
                materialized=read_source;secondary=read_secondary;
            } else if (!sink.shuffle_reads.empty()) {
                if (!adaptive_rules.coalesce) {
                     return;
                }
                materialized = read_source; secondary = read_secondary;
            }
            if (!materialized || (sink.shuffle_reads.empty() && !secondary)) {return;}

            if(!adaptive_state) {
                adaptive_state.emplace(active_plan);
            }
            std::optional<AdaptiveShuffleStatistics> observed_statistics;
            if (materialization_observer) {
                check(!secondary, "query-stage statistics require a single selected source");
                const auto current = outputs->materialization_snapshot(materialized->statistics.stage_id);
                check(current && current.get() == materialized, "adaptive selected source changed");
                std::set<uint32_t> ports;
                for (const auto &task : sink.tasks) for (const auto &input : task.inputs)
                    if (input.producer && input.producer->stage_id == materialized->statistics.stage_id)
                        ports.insert(input.producer->port);
                check(ports.size() == 1, "query-stage statistics require one Shuffle port");
                observed_statistics = materialization_observer->shuffle_statistics(current, *ports.begin());
                check(observed_statistics.has_value(), "missing current query-stage statistics");
                check(outputs->materialization_snapshot(materialized->statistics.stage_id) == current,
                    "adaptive selected source changed during observation");
            }
            AdaptiveDecisionDiagnostic choice;
            const auto tasks_before = sink.tasks.size();
            const auto log_decision = [&](const char *outcome, size_t tasks_after, size_t revised_stages) noexcept {
                if(!lemo_query_trace_enabled())return;
                capture_log([&] {
                    auto context=query_context();context.stage_id=id;
                    LogRecord record("master","aqe","DEBUG","adaptive_decision");
                    const char *rule="none";
                    switch(choice.candidate) {
                    case AdaptiveRule::None: break;
                    case AdaptiveRule::Coalesce: rule="coalesce";break;
                    case AdaptiveRule::Broadcast: rule="broadcast";break;
                    case AdaptiveRule::Skew: rule="skew";break;
                    case AdaptiveRule::NonEquiSplit: rule="non_equi_split";break;
                    case AdaptiveRule::SourceReplan: rule="source_replan";break;
                    }
                    record.context(context).field("outcome",outcome).field("candidate_rule",rule)
                        .field("tasks_before",uint64_t(tasks_before)).field("tasks_after",uint64_t(tasks_after))
                        .field("revised_stages",uint64_t(revised_stages))
                        .field("source_stage",uint64_t(materialized->statistics.stage_id))
                        .field("source_generation",materialized->generation)
                        .field("target_bytes",adaptive_rules.target_bytes)
                        .field("broadcast_threshold_bytes",adaptive_rules.broadcast_bytes)
                        .field("replication_budget_bytes",adaptive_rules.replication_bytes)
                        .field("coalesce_parallelism",uint64_t(adaptive_rules.coalesce_parallelism))
                        .field("broadcast_reason",choice.broadcast_reason).field("skew_reason",choice.skew_reason)
                        .field("coalesce_reason",choice.coalesce==AdaptiveCandidateResult::Disabled?"disabled":
                            choice.coalesce_reason.empty()?"not-reached":choice.coalesce_reason);
                    if(secondary)record.field("secondary_stage",uint64_t(secondary->statistics.stage_id))
                        .field("secondary_generation",secondary->generation);
                    if(read_group_bytes)record.field("coalesce_group_bytes",*read_group_bytes);
                    if(choice.join_input_bytes)record.field("left_bytes",(*choice.join_input_bytes)[0])
                        .field("right_bytes",(*choice.join_input_bytes)[1])
                        .field("left_source_stage",uint64_t(choice.join_input_stages[0]))
                        .field("right_source_stage",uint64_t(choice.join_input_stages[1]))
                        .field("left_output_port",uint64_t(choice.join_output_ports[0]))
                        .field("right_output_port",uint64_t(choice.join_output_ports[1]));
                    if(choice.skew_thresholds)record.field("left_skew_threshold",(*choice.skew_thresholds)[0])
                        .field("right_skew_threshold",(*choice.skew_thresholds)[1]);
                    if(choice.build_port)record.field("build_port",uint64_t(*choice.build_port));
                    if(choice.probe_tasks)record.field("probe_tasks",*choice.probe_tasks);
                    if(choice.broadcast_replication_bytes)
                        record.field("broadcast_replication_bytes",*choice.broadcast_replication_bytes);
                    if(choice.skew_extra_replication_bytes)
                        record.field("skew_extra_replication_bytes",*choice.skew_extra_replication_bytes);
                    emit_log(std::clog,std::move(record));
                });
            };
            check_cancelled();
            auto candidate_bases=task_bases;
            std::set<std::pair<uint32_t,uint32_t>> admitted_computations;
            auto prepared=adaptive_state->prepare_revision(plan(),id,*materialized,secondary,adaptive_rules,&choice,
                physical_plan.get(),[&](const AdaptivePlanRevision &candidate) {
                    return admit_adaptive_candidate(candidate, candidate_bases, admitted_computations);
                }, observed_statistics ? &*observed_statistics : nullptr);

            if(!prepared) {
                log_decision(choice.outcome,tasks_before,0);
                return;
            }

            const auto rule = prepared->revision().rule;
            const auto revised_stages = prepared->revision().revised_stages.size();
            // Retain the same immutable version used by admission. All owners
            // prepare/install on this serialized turn without copying the graph.
            install_adaptive_candidate(std::move(*prepared), candidate_bases, {});

            if (rule == AdaptiveRule::NonEquiSplit) capture_log([&] {
                LogRecord record("master", "coordinator", "INFO", "adaptive_non_equi_split");
                record.context(query_context()).field("stage_id", id)
                    .field("original_tasks", tasks_before)
                    .field("revised_tasks", find_stage(id).tasks.size())
                    .field("target_pairs", adaptive_rules.non_equi_target_pairs);
                diagnostics->events.append(log_message(std::move(record)));
            });
            log_decision("installed",find_stage(id).tasks.size(),revised_stages);

            };
            size_t group_index = 0;
            if (source_groups.empty()) prepare_one(nullptr,nullptr,parallelism,{});
            else for (const auto &sources : source_groups) {
                const auto group_parallelism = budgets.at(group_index);
                const auto group_bytes = group_sizes.at(group_index++);
                const auto *left = outputs->materialization(sources.first);
                const auto *right = sources.second == UINT32_MAX ? nullptr : outputs->materialization(sources.second);
                if (!left || (sources.second != UINT32_MAX && !right)) {
                     continue;
                }
                prepare_one(left,right,group_parallelism,has_shuffle_reads?std::optional<uint64_t>(group_bytes):std::nullopt);
            }

        };
        dag_callbacks.make_task_factory = make_request_factory;
        dag_callbacks.versioned_scan_dependency = [&](uint32_t producer) {
            return versioned_scan_producers.count(producer) != 0;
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
        dag.run(*task_scheduler, dag_callbacks);

        std::vector<Selected> results;
        std::vector<fs::path> result_files;
        while (true) {
            results = outputs->completed(plan().result_stage);
            const auto missing = find_stage(plan().result_stage).tasks.empty() ? std::optional<TaskIdentity>{} :
                prepare_result_files(results, plan().result_port, result_files);
            if (!missing) break;
            if (remote_result) discard_remote_results();
            dag.output_lost(*missing, *task_scheduler, dag_callbacks, remote_result ?
                "final result retention unavailable; DAGScheduler resubmission" :
                "final Worker output unavailable; DAGScheduler resubmission");
            dag.run(*task_scheduler, dag_callbacks);
        }

        execution_definition = active_plan;
        if (native_job) native_job->prepare_result(active_plan, outputs->materialization_snapshot(plan().result_stage));
        const auto &result_stage = find_stage(plan().result_stage);
        // Spark collect preserves RDD partition order even without an explicit
        // Sort. Native result Jobs therefore concatenate selected partition
        // files in their Task order; parallel Parquet scans can reorder them.
        const bool ordered_result=bool(native_job) || (result_stage.native_fragment->range && result_stage.native_fragment->range->role==NativeRangeRole::Sort && result_stage.native_fragment->partitioning.scope==NativePartitionScope::RangeSort);
        const auto output = table_mode ? finish_table(results) : result_stage.tasks.empty() ?
            finish_empty(result_stage, plan().result_port) : (remote_result ? finish_remote_partitioned() : finish(result_files,ordered_result));
        // Publication has won cancellation. Listener/action failures are a
        // separate result and cannot revoke the committed execution outcome.
        if (native_job) native_job->published(remote_result ? remote_result_receipt : local_result_receipt, remote_result);

        // Publish diagnostics only after successful query publication, from the final
        // selection set (including lineage and final-fetch recomputations).

        try {
            std::ostringstream diagnostic;
            diagnostic << "lemo_stage_statistics 1\nvalidity published_query_only\n";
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
        return output;
    }

    std::shared_ptr<ExecutionLifecycle> lifecycle;
    TableAttemptObserver table_attempt;
    void close_materialization_observer(std::exception_ptr error) noexcept {
        auto observer = std::move(materialization_observer);
        if (!observer) return;
        // Observer settlement cannot replace the execution's original outcome.
        try { observer->close(error); }
        catch (...) {}
    }
    void cleanup() noexcept {
        // Resource cleanup cannot change an already published result or query error.

        try {
            // If detaching fails, do not delete resources still reachable by
            // scheduler callbacks. Cleanup must not replace the query outcome.
            task_scheduler->detach();
            if (native_job) native_job->close(execution_error);
            dag_graph.reset();
            if (outputs && !materializations) outputs->retire();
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
            if (materializations) {
                auto &scope = *materializations->impl_;
                check(!scope.closed && scope.active, "SQL cleanup outside active Job");
                scope.cleanup.push_back({task_scheduler, scheduling, outputs, job});
                if (!execution_error && execution_definition && native_job_compilation && outputs)
                    scope.producers.push_back({execution_definition, native_job_compilation, outputs});
                scope.active = false;
                {
                    std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
                    final_executor.reset();
                }
                local_execution_drained = true;
                if (lifecycle) lifecycle->local_drained();
                return;
            }
            const auto workers = task_scheduler->cleanup_workers();
            for (const auto &node : workers) {
                if (node.incarnation.empty()) continue;
                bool closed = false;
                try {
                    // Draining is an accepted background-cleanup handoff.
                    // Registry retains unconfirmed reservations and retries;
                    // do not poll physical reclamation on the result path.
                    closed = task_scheduler->close_query(node);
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
            {
                std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
                final_executor.reset();
            }
            local_execution_drained = true;
            if(lifecycle)lifecycle->local_drained();
            if (outputs) outputs->release();
            for (const auto &name : {"mirror", "recovered", "final-input", "partition-keys", "spill", "result.tmp.parquet"}) {
                std::error_code error;
                const auto removed=fs::remove_all(job / name, error);
                if(!removed && !error)continue;
                capture_log([&] {log.append(LogRecord("master", "coordinator", error ? "WARN" : "INFO", "local_cleanup")
                    .field("message", error.message()).context(query_context()).field("path", name)
                    .field("state", error ? "unconfirmed" : "removed"));});
            }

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
            check(is_table_output(manifest) && !manifest.outputs.empty(),"invalid selected table output");
            if(!manifest.outputs.front().uri.empty()) {
                check(manifest.outputs.size()==task.sha256.size(),"table candidate receipt count differs");
                for(size_t index=0;index<manifest.outputs.size();++index)
                    check(!manifest.outputs[index].uri.empty() && manifest.outputs[index].sha256==task.sha256[index],
                          "table candidate digest differs");
                selected_outputs.push_back(std::move(manifest));continue;
            }
            check(manifest.outputs.size()==1,"invalid legacy table output count");
            auto &file = manifest.outputs.front();
            const auto destination = directory / (task_name(manifest.identity) + ".parquet");
            const auto receipt = publish_local_file(file.path, destination);
            check(receipt.bytes == file.bytes, "table output size changed");
            file.path = destination;
            selected_outputs.push_back(std::move(manifest));
        }
        // Selection is a process-local handoff. Transaction/Catalog owns durable
        // operation identity, file registration and commit confirmation.
        std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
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
    std::optional<TaskIdentity> prepare_remote_results(const std::vector<Selected> &selected,uint32_t port) {
        struct Input {const Selected *selected;size_t output;};
        std::vector<Input> inputs;std::vector<RemoteResultFile> ordered;std::vector<std::string> owners;
        const auto append=[&](const Selected &item,size_t i) {
            const auto &file=item.local.outputs[i];
            check(ordered.size()<10000,"remote result file limit");
            inputs.push_back({&item,i});owners.push_back(item.worker.endpoint.str()+" "+item.worker.incarnation);
            ordered.push_back({item.local.identity,static_cast<uint32_t>(i),item.worker.endpoint,item.worker.incarnation,
                remote_task_key(item.local.identity)+"-result-"+std::to_string(i)+"-held",file.bytes,item.sha256.at(i),
                query_result_storage_root().rfind("hdfs://",0)==0?item.worker.worker_id:std::string{}});
        };
        std::optional<Input> empty_result;
        for(const auto &item:selected)for(size_t i=0;i<item.local.outputs.size();++i) {
            const auto &file=item.local.outputs[i];
            if(!table_mode && file.port!=port)continue;
            if(!table_mode && !file.rows) {
                if(!empty_result)empty_result=Input{&item,i};
                continue;
            }
            append(item,i);
        }
        if(ordered.empty() && empty_result)append(*empty_result->selected,empty_result->output);
        check(!ordered.empty(),"empty remote result selection");
        remote_result_files.reserve(ordered.size());
        constexpr uint32_t lease_ms=3600000;
        master_detail::ResultRetentionBatch batch(std::move(owners),options.result_retention_concurrency,
            std::chrono::milliseconds(lease_ms/3));
        const auto failure=batch.run(CancellationContext([this] {check_cancelled();}).with(result_cancellation.token()),
            [&](size_t i) {remote_result_files.push_back(ordered[i]);},
            [&](size_t i,bool renew,const CancellationContext &stop,std::function<void()> completed) {
                const auto &file=ordered[i];
                if(renew)return NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms))
                    .renew_result_async(file.incarnation,file.key,lease_ms,stop,std::move(completed));
                const auto &input=inputs[i];
                return NetworkClient(file.owner,std::max(3000,options.task_timeout_ms))
                    .retain_result_async(file.incarnation,input.selected->local,static_cast<uint32_t>(input.output),
                        file.sha256,lease_ms,stop,std::move(completed));
            });
        check_cancelled();
        if(failure) {
            try {std::rethrow_exception(failure->error);}
            catch(const NetworkError &) {return ordered.at(failure->index).identity;}
        }
        // Completion order never becomes the public partition order. The
        // attempted-hold ledger above also survives every failure/unknown reply.
        remote_result_files=std::move(ordered);return {};
    }
    std::optional<std::set<int64_t>> read_partition_keys(const ScanKeyDomain &domain) try {
        const auto stop = CancellationContext([this] { check_cancelled(); }).with(result_cancellation.token());
        const auto directory = job / "partition-keys";
        fs::create_directories(directory);
        std::string paths;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        for (const auto &block : domain.blocks) {
            check_cancelled();
            if (block.empty) continue;
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now()).count();
            if (remaining <= 0) return {};
            const auto path = directory / (remote_task_key(block.producer) + "-" +
                output_file_name(block.port,block.partition));
            if (!fs::exists(path)) {
                NetworkClient(block.file.owner,static_cast<int>(remaining))
                    .download(block.file.key,block.file.bytes,path,stop);
            }
            if (fingerprint_local_file(path,stop).sha256 != block.sha256) {
                fs::remove(path);
                return {};
            }
            if (!paths.empty()) paths += ",";
            paths += sql_string(path.string());
        }
        std::set<int64_t> keys;
        if (paths.empty()) return keys;
        DuckDBExecutor executor((directory / "spill").string());
        const auto key = sql_identifier(domain.schema.at(domain.key_column).name);
        const auto subscription = stop.subscribe([&executor] { executor.request_stop(); });
        stop();
        executor.query("SELECT DISTINCT CAST(" + key + " AS BIGINT) FROM read_parquet([" + paths + "]) WHERE " +
            key + " IS NOT NULL LIMIT 10001", [&](duckdb_data_chunk chunk) {
                stop();
                const auto column = duckdb_data_chunk_get_vector(chunk,0);
                const auto values = static_cast<const int64_t *>(duckdb_vector_get_data(column));
                keys.insert(values,values + duckdb_data_chunk_get_size(chunk));
                return true;
            });
        stop();
        if (keys.size() > 10000) return {};
        return keys;
    } catch (const Cancelled &) {
        throw;
    } catch (const std::runtime_error &error) {
        check_cancelled();
        capture_log([&] {
            log_stderr("master","coordinator","INFO","partition_keys_unavailable",error.what(),{},query_context());
        });
        return {};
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
        if(remote_result)return prepare_remote_results(selected,port);
        for (auto &item : selected) for (size_t i = 0; i < item.local.outputs.size(); ++i) {
            const auto &file = item.local.outputs[i];
            if (!table_mode && file.port != port) continue;
            if(table_mode && !file.uri.empty())continue;
            check_cancelled();
            try {
                if (!download_result_file(item, i)) return item.local.identity;
                if (!table_mode) local_files.push_back(file.path);
            } catch (const NetworkError &) {
                check_cancelled();return item.local.identity;
            }
        }
        return {};
    }
    fs::path publish_result(const fs::path &staged, const fs::path &result) {
        // Both read-result forms publish at the same cancellation boundary.
        // Table handoff retains its separate transaction intent/receipt contract.
        auto receipt = fingerprint_local_file(staged, [this] { check_cancelled(); });
        std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
        check_cancelled();
        fs::rename(staged, result);
        local_result_receipt = std::move(receipt);
        terminal = true;
        return result;
    }
    fs::path finish_empty(const PlanStage &stage, uint32_t result_port) {
        check(stage.tasks.empty() && !stage.table_output && outputs->ready(stage.id),
            "empty result requires a completed zero-task read Stage");
        const auto schema = stage_output_schema(stage, result_port);
        validate_schema(schema);
        auto receipt = fingerprint_bytes("LEMO_EMPTY_RESULT 1\n" + describe_schema(schema));
        std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
        check_cancelled();
        if (remote_result) { remote_result_receipt = std::move(receipt); remote_result_published = true; }
        else local_result_receipt = std::move(receipt);
        sealed_empty_result = true; terminal = true;
        return {};
    }
    fs::path finish_remote_partitioned() {
        check_cancelled();check(!remote_result_files.empty(),"remote result preparation missing");
        std::ostringstream marker;
        marker << "LEMO_REMOTE_RESULT 1\n" << std::quoted(query) << ' ' << remote_result_files.size() << '\n';
        for(const auto &file:remote_result_files) {
            marker << file.identity.stage_id << ' ' << file.identity.task_id << ' ' << file.identity.attempt_id << ' '
                << file.output << ' ' << std::quoted(file.owner.str()) << ' ' << std::quoted(file.incarnation) << ' '
                << std::quoted(file.key) << ' ' << file.bytes << ' ' << std::quoted(file.sha256) << '\n';
        }
        const auto text=marker.str();check(text.size()<=4*1024*1024,"remote result manifest exceeds limit");
        auto receipt=fingerprint_bytes(text);
        {
            std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
            check_cancelled();
            remote_result_receipt=std::move(receipt);
            remote_result_published=true;terminal=true;
        }
        // Explicit diagnostics cannot decide publication or prevent handoff.
        const auto *result_sink=lemo::get_environment("LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY");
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
                std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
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

NetworkCoordinator::NetworkCoordinator(fs::path job, NetworkOptions options, SchedulingHooks scheduling,
    std::shared_ptr<TaskSchedulerImpl> scheduler, fs::path diagnostic_spool, AsyncLogFile history,
    std::shared_ptr<QueryMaterializationScope> materializations)
    : impl_(std::make_unique<Impl>(std::move(job), options, std::move(scheduling), std::move(scheduler),
          std::move(diagnostic_spool), std::move(history), std::move(materializations))) {}
void NetworkCoordinator::attach_table_attempt_observer(TableAttemptObserver observer) {
    impl_->table_attempt = std::move(observer);
}
void NetworkCoordinator::attach_graph_install_abort_check(std::function<bool(const ValidatedAdaptivePlan &)> check) {
    if (impl_->used) throw std::logic_error("graph installation check must be attached before execution");
    impl_->graph_install_abort_check = std::move(check);
}
void NetworkCoordinator::attach_observed_materialization(ObservedMaterialization callback) {
    if (impl_->used) throw std::logic_error("materialization observation must be attached before execution");
    impl_->observed_materialization = std::move(callback);
}
void NetworkCoordinator::attach_lifecycle(std::shared_ptr<ExecutionLifecycle> lifecycle) {
    if(!lifecycle)return;
    lifecycle->bind(impl_->query);
    impl_->lifecycle=std::move(lifecycle);
}
NetworkCoordinator::~NetworkCoordinator() = default;
fs::path NetworkCoordinator::run(const ExecutionPlan &plan, std::shared_ptr<const ExecutionPlanSnapshot> snapshot) {
    try {
        if(impl_->lifecycle)impl_->lifecycle->execution_started();
        const auto result = impl_->execute(plan,std::move(snapshot));
        impl_->close_materialization_observer(nullptr);
        impl_->cleanup();

        return result;
    }
    catch (...) {
        impl_->execution_error = std::current_exception();
        impl_->close_materialization_observer(impl_->execution_error);
        std::error_code statistics_error;
        fs::remove(impl_->job / "stage-statistics.txt", statistics_error);
        fs::remove(impl_->job / "stage-statistics.tmp", statistics_error);
        {
            std::lock_guard<SchedulingMutex<std::mutex>> lock(impl_->terminal_mutex);
            impl_->terminal = true;
        }
        std::error_code ignored;
        fs::remove(impl_->job / "result.tmp.parquet", ignored);
        impl_->task_scheduler->abandon(impl_->cancelled.load());
        impl_->cleanup();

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
    if (impl_->remote_result) check(impl_->remote_result_published && (impl_->sealed_empty_result || !impl_->remote_result_files.empty()), "remote execution did not publish its files");
    auto receipt=impl_->remote_result?impl_->remote_result_receipt:impl_->local_result_receipt;
    return {std::move(artifact), std::move(impl_->remote_result_files),receipt.bytes,std::move(receipt.sha256),impl_->sealed_empty_result};
}
DeliveredQueryResult NetworkCoordinator::execute_result(const CompiledQuery &plan, QueryResultDelivery delivery) {
    impl_->native_job_compilation=plan.native_job;
    struct ReleaseNativeJob {std::shared_ptr<const NativeJobCompilation> &definition;
        ~ReleaseNativeJob(){definition.reset();}} release_native_job{impl_->native_job_compilation};
    impl_->preparation_factory=plan.preparation;
    struct ReleasePreparation {ExecutionPreparationFactory &factory;~ReleasePreparation(){factory={};}} release_preparation{impl_->preparation_factory};
    impl_->physical_plan=plan.adaptive;
    struct ReleasePlanning { std::shared_ptr<const AdaptivePhysicalPlan> &context; ~ReleasePlanning(){context.reset();} } release{impl_->physical_plan};
    return execute_result(static_cast<const ExecutionPlan &>(plan),delivery);
}
DeliveredQueryResult NetworkCoordinator::execute_result(std::shared_ptr<const ExecutionPlanSnapshot> plan,
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive, QueryResultDelivery delivery, ExecutionPreparationFactory preparation) {
    return execute_result(QueryExecutionDefinition{std::move(plan), std::move(adaptive), std::move(preparation)}, delivery);
}
DeliveredQueryResult NetworkCoordinator::execute_result(QueryExecutionDefinition definition, QueryResultDelivery delivery) {
    check(bool(definition.plan), "missing execution definition");
    impl_->adaptive_controller = std::move(definition.adaptive_controller);
    struct ReleaseController { std::shared_ptr<const AdaptiveControllerContext> &value;
        ~ReleaseController(){value.reset();} } release_controller{impl_->adaptive_controller};
    impl_->native_job_compilation=std::move(definition.native_job);
    struct ReleaseNativeJob {std::shared_ptr<const NativeJobCompilation> &value;
        ~ReleaseNativeJob(){value.reset();}} release_native_job{impl_->native_job_compilation};
    impl_->physical_plan=std::move(definition.adaptive);
    impl_->preparation_factory=std::move(definition.preparation);
    struct ReleasePreparation {ExecutionPreparationFactory &factory;~ReleasePreparation(){factory={};}} release_preparation{impl_->preparation_factory};
    struct ReleasePlanning { std::shared_ptr<const AdaptivePhysicalPlan> &context; ~ReleasePlanning(){context.reset();} } release{impl_->physical_plan};
    // Keep the argument owner alive while run borrows its plan reference.
    return execute_result_impl(definition.plan->plan(), delivery, definition.plan);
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
bool NetworkCoordinator::confirm_table_execution_drained() const {
    if (!impl_->table_mode || !impl_->local_execution_drained) return false;
    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::now() + std::chrono::seconds(1);
    for (const auto &worker : impl_->task_scheduler->cleanup_workers()) {
        if (worker.incarnation.empty()) return false;
        while (true) {
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
            if (remaining.count() <= 0) return false;
            const auto timeout = std::min(impl_->options.rpc_timeout_ms, static_cast<int>(remaining.count()));
            if (NetworkClient(worker.endpoint, timeout).close_query(worker.incarnation, impl_->query)) break;
            std::this_thread::sleep_for(std::min(remaining, std::chrono::milliseconds(20)));
        }
    }
    return true;
}
bool NetworkCoordinator::request_cancel(bool before_table_commit) { return impl_->request_cancel(before_table_commit); }
std::shared_ptr<const NetworkCoordinator::Diagnostics> NetworkCoordinator::diagnostics() const {return impl_->diagnostics;}
ShuffleMetadataPage NetworkCoordinator::shuffle_metadata(const ShuffleMetadataRequest &request) const {
    impl_->check_cancelled();
    return impl_->shuffle_metadata.page(request);
}
const std::string &NetworkCoordinator::query_id() const { return impl_->query; }
bool NetworkCoordinator::adaptive_replanning_enabled() const { return impl_->options.aqe_enabled; }
uint32_t NetworkCoordinator::adaptive_default_parallelism() const {
    auto lock = impl_->task_scheduler->lock_state();
    return impl_->task_scheduler->default_parallelism_locked();
}
const std::vector<RemoteAttempt> &NetworkCoordinator::attempts() const { return impl_->task_scheduler->attempts(); }
} // namespace lemo
