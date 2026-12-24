#include "adaptive_installation.hpp"
#include "source_proposal_trace.hpp"
#include "disk_cache_fill.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/common/environment.hpp"
#include "table_attempt_observation.hpp"
#include "metric_inputs.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/master/native_job.hpp"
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

SqlExecutionDomain::SqlExecutionDomain() : query_(query_token()) {}
void SqlExecutionDomain::drain_preparation_reads() noexcept {
    auto reads = std::move(preparation_reads_);
    for (const auto &read : reads) {
        try { read->local_drained(); }
        catch (...) { note_log_capture_failure(); }
    }
}
SqlExecutionDomain::~SqlExecutionDomain() {
    if(closed_ || !scheduler_)return;
    // Last native owner is a SQL-scope abort, never successful publication.
    // Reuse the same close protocol; unknown exits remain Registry-owned.
    try {
        scheduler_->detach();
        if(outputs_)outputs_->retire();
        scheduler_->close_queries(scheduler_->cleanup_workers(),[&](const auto &worker,bool closed,std::exception_ptr) {
            try{if(closing_hooks_.finish_query)closing_hooks_.finish_query(worker,query_,closed);}catch(...){}
        });
        if(outputs_) {outputs_->release();outputs_->retire_diagnostics(diagnostics_directory_);}
        closed_=true;
        drain_preparation_reads();
    } catch(...) {note_log_capture_failure();}
}


struct NetworkCoordinator::Impl {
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
    std::shared_ptr<SqlExecutionDomain> domain;
    bool preparation_job = false;
    std::set<uint32_t> exchange_preparation_roots;
    PreparedExchangeOutputs prepared_exchanges;
    DiskCacheGeneration *cache_fill = nullptr;
    std::map<uint64_t,std::shared_ptr<const DiskCacheGeneration>> cache_read_generations;
    struct CacheReadBindings {
        Impl &impl;
        CacheReadBindings(Impl &owner, const std::vector<std::shared_ptr<const DiskCacheGeneration>> &generations)
            : impl(owner) {
            decltype(impl.cache_read_generations) bindings;
            for (const auto &generation : generations)
                check(generation && bindings.emplace(generation->identity(),generation).second,
                    "duplicate or missing live cache generation");
            impl.cache_read_generations = std::move(bindings);
        }
        ~CacheReadBindings() { impl.cache_read_generations.clear(); }
    };
    bool cache_fill_ready = false;
    std::string query;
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
        fs::path diagnostic_spool, AsyncLogFile query_history, std::shared_ptr<SqlExecutionDomain> shared_domain, bool preparation)
        : scheduling(std::move(hooks)), scheduler_owner(std::move(scheduler)), job(fs::absolute(directory).lexically_normal()),
          domain(std::move(shared_domain)), preparation_job(preparation), query(domain ? domain->query_ : query_token()),
          options(settings), history(std::move(query_history)) {
        check(!domain || (!domain->closed_ && !domain->active_), "SQL execution domain is closed or already running a Job");
        SchedulingHooks domain_hooks;
        fs::path domain_diagnostics;
        if(domain) {
            domain_hooks=scheduling;
            domain_diagnostics=domain->diagnostics_directory_.empty() ? job.parent_path()/".query-shuffle"/query : domain->diagnostics_directory_;
        }
        check(bool(scheduler_owner), "master scheduler owner required");
        check(scheduling.discover && (scheduling.reserve && scheduling.release && scheduling.valid && scheduling.accept && scheduling.finish_query), "incomplete scheduling hooks");
        check(options.max_attempts > 0 && options.max_attempts <= 1000 &&
        options.max_consecutive_stage_attempts > 0 && options.max_consecutive_stage_attempts <= uint32_t(INT32_MAX) &&
        options.max_stage_attempts > 0 && options.max_stage_attempts <= uint32_t(INT32_MAX) &&
              options.rpc_timeout_ms > 0 && options.rpc_timeout_ms <= 60000 &&
              options.task_timeout_ms >= 0 && options.task_timeout_ms <= 3600000 &&
              options.admission_timeout_ms >= 0 && options.admission_timeout_ms <= 3600000 &&
              options.result_retention_concurrency>=1 && options.result_retention_concurrency<=4, "invalid workers/retry/timeout settings");
        fs::create_directories(job.parent_path());
        check(fs::create_directory(job), "job directory already exists");
        // The Impl destructor is not run when construction throws. Register
        // rollback at the exact successful creation point, before logging or
        // scheduler initialization can fail; never claim an existing path.
        struct DirectoryRollback {
            const fs::path &job;
            const std::shared_ptr<Diagnostics> &diagnostics;
            bool committed = false;
            ~DirectoryRollback() {
                if (committed) return;
                try {
                    try {
                        if (!diagnostics->owned_directory.empty())
                            retire_log_files({diagnostics->events}, diagnostics->owned_directory);
                    } catch (...) { note_log_capture_failure(); }
                    std::error_code ignored;
                    fs::remove_all(job, ignored);
                    if (ignored) note_log_capture_failure();
                } catch (...) { note_log_capture_failure(); }
            }
        } rollback{job, diagnostics};
        auto log_directory=job;
        if(!diagnostic_spool.empty()) {
            const auto owned=fs::absolute(diagnostic_spool)/(domain ? query+"-"+job.filename().string() : query);
            try {
                fs::create_directories(owned);
                const auto events = owned / "events.log";
                std::ofstream initial(events);
                initial.close();
                check(bool(initial), "cannot create diagnostic spool file");
                // Only the Query directory exposes events.log. Preparation Jobs
                // are observed through Diagnostics, even after their private
                // directories are removed. Keep their independent spool and tail.
                if (!preparation_job) fs::create_hard_link(events, job / "events.log");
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
            // Registry already verified this immutable incarnation capability.
            // Dispatch consumes that same registration snapshot; never re-probe
            // Inventory while holding a Worker slot and a send credit.
            if(worker.result_lease_protocol!=2)
                throw WorkerCapabilityError("Worker does not support result lease protocol 2; upgrade matching Worker before cursor execution");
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
        callbacks.prepare_snapshot = [](RemoteTask request) { return CheckedRemoteTaskSnapshot::prepare(std::move(request)); };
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
            check_cancelled();
            auto selected = std::make_shared<Selected>(
                OutputTracker::prepare_selected(request.spec, result, worker, hashes));
            PreparedTaskResult prepared;
            if (!result.metrics.empty()) {
                prepared.prepare_metrics = [this, selected](const RemoteTask &task, const ResultManifest &receipt) {
                    check_cancelled();
                    if (!native_job) throw std::logic_error("Task metrics require the original native Job adapter");
                    std::optional<NetworkClient> client;
                    const auto cancelled = [this] { check_cancelled(); };
                    return master_detail::prepare_metric_inputs(job, remote_task_key(receipt.identity), receipt,
                        selected->has_compact_empty_buckets() ? nullptr : &selected->local,
                        [&](const std::string &key, uint64_t bytes, const fs::path &path) {
                            if (!client) client.emplace(selected->worker.endpoint, std::max(3000, options.rpc_timeout_ms));
                            client->download(key, bytes, path, cancelled);
                        }, cancelled, [&](const ResultManifest &local) {
                            return native_job->prepare_task_metrics(task.spec, local);
                        });
                };
            }

            if (selected->has_compact_empty_buckets()) prepared.compact_receipt = selected->local;
            prepared.selected = [this, selected] {
                outputs->selected(std::move(*selected));
            };
            return prepared;
        };
        callbacks.event = [this](const RemoteAttempt &attempt) { record(attempt); };
        if(domain && domain->scheduler_) {
            task_scheduler=domain->scheduler_;
            task_scheduler->rebind_job(std::move(callbacks));
        } else task_scheduler = scheduler_owner->create_query(query, options, scheduling, std::move(callbacks));
        try {
            task_scheduler->initialize();
        } catch (...) {
            // A shared control turn may already hold this context. Fence it
            // before constructor unwinding destroys the callback owner.
            task_scheduler->detach();
            throw;
        }
        if (lemo_query_trace_enabled() && !(domain && domain->scheduler_)) capture_log([&] {
            LogRecord record("master", "coordinator", "DEBUG", "scheduling_policy");
            record.context(query_context())
                .field("task_execution_timeout_ms", options.task_timeout_ms)
                .field("task_admission_timeout_ms", options.admission_timeout_ms)
                .field("rpc_timeout_ms", options.rpc_timeout_ms)
                .field("remote_result_rpc_timeout_ms", master_detail::remote_result_rpc_timeout_ms)
                .field("max_attempts", options.max_attempts)
                .field("max_consecutive_stage_attempts", task_scheduler->max_consecutive_stage_attempts())
                .field("configured_max_stage_attempts", options.max_stage_attempts)
                .field("max_stage_attempts", task_scheduler->max_stage_attempts())
                .field("query_result_retain_concurrency", options.result_retention_concurrency);
            diagnostics->events.append(std::move(record));
        });
        if(domain) {
            domain->scheduler_=task_scheduler;domain->active_=true;
            domain->closing_hooks_=std::move(domain_hooks);
            domain->diagnostics_directory_=std::move(domain_diagnostics);
        }
        rollback.committed = true;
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
        record.context(attempt_context(attempt)).field("state",state).field("message",detail);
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

    fs::path execute(const ExecutionPlan &original_plan, std::shared_ptr<const ExecutionPlanSnapshot> definition) {

        check_cancelled();
        check(!used, "coordinator instances run one Job only");
        check(!definition || definition->query() == query,"execution definition belongs to another query");
        auto active_plan = definition ? std::move(definition) : make_plan_snapshot(original_plan, query);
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
            if(domain && domain->outputs_) {
                domain->outputs_->begin_job(active_plan);return domain->outputs_;
            }
            auto tracker=std::make_shared<StageOutputTracker>(active_plan, query,
                original_sha256, domain ? domain->diagnostics_directory_ : job, scheduling.request_id, scheduling.master_session);
            if(domain)domain->outputs_=tracker;
            return tracker; }();
        if (policy_plan && policy_plan->materialization_observer) {
            materialization_observer = policy_plan->materialization_observer(active_plan, adaptive_controller);
            check(bool(materialization_observer), "null adaptive materialization observer");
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
                    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
                        if (empty->contains(port, bucket))
                            domain.blocks.push_back({selected->local.identity, selected->worker.incarnation, port,
                                bucket, {}, empty_sha256(), true});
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
        detail::StageTaskBases task_bases;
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
            auto selected_inputs = std::make_shared<const OutputTracker::InputSnapshot>(outputs->inputs(planned.id));
            shuffle_metadata.track(*selected_inputs);
            std::map<std::pair<uint32_t,uint32_t>,std::shared_ptr<const ShuffleMetadataRegistry::View>> shared_views;
            PlanShuffleDomains domains(active_plan->plan());
            for (const auto &task : planned.tasks) for (const auto &input : task.inputs) if (input.shuffle && input.shuffle->map_begin != input.shuffle->map_end) {
                check(options.shuffle_metadata_endpoint.port,"shared Shuffle metadata endpoint unavailable");
                const auto &domain = domains.check(input);
                const auto key = std::make_pair(domain.stage,domain.port);
                if (!shared_views.count(key)) shared_views.emplace(key,shuffle_metadata.publish(query,domain,*selected_inputs));
            }
            // Concrete inputs need the same immutable qualification lifetime as
            // paged inputs, after the Stage's lazy factory has expanded its Tasks.
            std::shared_ptr<const void> read_hold;
            if (!selected_inputs->empty())
                read_hold = std::make_shared<const std::pair<decltype(selected_inputs),decltype(shared_views)>>(
                    selected_inputs,shared_views);
            return [snapshot = active_plan, bases = std::move(bases), shared_views = std::move(shared_views), read_hold,
                    tracker = options.shuffle_metadata_endpoint, scan_keys=std::move(scan_keys),
                    cache_generations = cache_read_generations,
                    partition_files = std::move(partition_files), tasks = std::move(tasks), master_session = scheduling.master_session,
                    common=std::make_shared<master_detail::StageBroadcastDescriptions>(broadcast_budget,selected_inputs),
                    cancellation=result_cancellation.token(),
                    reuse=!std::any_of(planned.tasks.begin(),planned.tasks.end(),[](const auto &task) { return std::any_of(task.inputs.begin(),task.inputs.end(),[](const auto &input) { return bool(input.shuffle); }); }) && options.broadcast_metadata_reuse && options.task_definition_reuse](const TaskIdentity &identity) {
                const auto check_active=[&] { if(cancellation.cancelled()) throw Cancelled(); };
                check_active();
                check(snapshot && identity.query_id == snapshot->query(), "task factory query mismatch");

                const auto &task = *tasks.at(identity.task_id);
                RemoteTask request;
                request.spec = bases.at(task.native_variant)->bind_without_inputs(task, identity, "/network/output");
                request.shuffle_snapshot_hold = read_hold;
                request.scan_keys=scan_keys;
                if(identity.stage_id==snapshot->plan().result_stage && !request.spec.table_output)
                    request.spec.result_port=snapshot->plan().result_port;
                // Standalone Range and collection recipes use the existing dense output protocol.
                request.spec.sparse_shuffle=!request.spec.range_partition && !request.spec.collection_partition &&
                    identity.stage_id!=snapshot->plan().result_stage &&
                    std::any_of(request.spec.output_ports.begin(),request.spec.output_ports.end(),[](const auto &port) {
                        return partitioned_output(port.layout) && port.buckets>1;
                    });
                const auto &inputs=common->inputs();
                auto *entry=reuse?common->prepare(task,request.spec):nullptr;
                const auto description=entry?entry->description:nullptr;
                std::set<uint32_t> pruned_inputs;
                ShuffleMetadataRegistry::WorkerLocations preferred_shuffle_workers;
                std::vector<ShuffleMetadataRegistry::WorkerLocations> paired_workers;
                std::set<uint32_t> mapper_inputs, reducer_inputs;
                std::map<uint32_t,size_t> pair_inputs;
                const auto *fragment=task_native_fragment(request.spec);
                const bool hash_pairs=fragment && is_hash_partition_pair_format(fragment->format_version);
                for (const auto &port : task.input_ports) {
                    if (port.kind == PartitionReadKind::MapRange)
                        mapper_inputs.insert(port.inputs.begin(),port.inputs.end());
                    else if (port.kind == PartitionReadKind::PartitionPairs) {
                        for (auto input : port.inputs) pair_inputs.emplace(input,paired_workers.size());
                        if (hash_pairs) paired_workers.emplace_back();
                    } else if (port.kind == PartitionReadKind::Shuffle)
                        reducer_inputs.insert(port.inputs.begin(),port.inputs.end());
                }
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
                        const auto slot=uint32_t(request.spec.inputs.size());
                        const auto pair=pair_inputs.find(slot);
                        const bool complete=read.map_begin==0 && read.map_end==view.selected.size();
                        if (hash_pairs && pair!=pair_inputs.end()) {
                            auto &preferred=paired_workers.at(pair->second);
                            if (complete) view.add_reducer_preferences(ref.partition,read.bucket_end,preferred);
                            else view.add_mapper_preferences(read.map_begin,read.map_end,preferred);
                        } else if (mapper_inputs.count(slot) || (pair!=pair_inputs.end() && !complete)) {
                            view.add_mapper_preferences(read.map_begin,read.map_end,preferred_shuffle_workers);
                        } else if (reducer_inputs.count(slot) && complete) {
                            view.add_reducer_preferences(ref.partition,read.bucket_end,preferred_shuffle_workers);
                        }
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
                    if (input.cache) {
                        const auto generation = cache_generations.find(input.cache->generation);
                        check(generation != cache_generations.end(),"cache input has no live generation binding");
                        check(input.cache->partition < generation->second->partition_count(),
                            "cache partition is outside the bound generation");
                        const auto schema = generation->second->storage_schema();
                        const auto part = generation->second->partition(input.cache->partition);
                        if (!schema || !part) throw CachePartitionUnavailable(input.cache->generation,input.cache->partition);
                        const auto index = static_cast<uint32_t>(request.files.size());
                        const auto port = std::find_if(task.input_ports.begin(), task.input_ports.end(),
                            [&](const auto &binding) {
                                return std::find(binding.inputs.begin(), binding.inputs.end(), index) != binding.inputs.end();
                            });
                        const auto fragment = task_native_fragment(request.spec);
                        check(port != task.input_ports.end() && fragment, "cache read has no native port binding");
                        const auto source = std::find_if(fragment->sources.begin(), fragment->sources.end(),
                            [&](const auto &binding) { return binding.port == port->port; });
                        check(source != fragment->sources.end() && source->schema == *schema,
                            "cache read schema differs from its sealed generation");
                        request.input_sha256.emplace(index,part->fingerprint.sha256);
                        request.spec.inputs.push_back({fs::path("/network") /
                            ("input-" + std::to_string(index) + ".parquet"),part->fingerprint.bytes});
                        request.files.push_back(part->file);
                        continue;
                    }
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
                            check(selected.sha256.at(offset)==empty_sha256(),"empty Shuffle proof mismatch");
                            request.spec.inputs.push_back({{},0,{},true});request.files.push_back({});continue;
                        }
                        file = selected.sources.at(offset);
                        sha256 = selected.sha256.at(offset);
                        const auto index = static_cast<uint32_t>(request.files.size());
                        request.input_sha256.emplace(index, sha256);
                        if (tracker.port)
                            request.input_checks.emplace(index,ShuffleOutputCheck{tracker,
                                {selected.local.identity,selected.worker.incarnation,ref.port,ref.partition,{}}});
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
                if (paired_workers.size()==2) {
                    const auto preferred=ShuffleMetadataRegistry::paired_preferences(paired_workers[0],paired_workers[1]);
                    preferred_shuffle_workers.insert(preferred.begin(),preferred.end());
                }
                request.preferred_shuffle_workers.assign(preferred_shuffle_workers.begin(),preferred_shuffle_workers.end());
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
            check((native_job_compilation->action == NativeJobCompilation::Action::TableWrite) == table_mode,
                "native Job action differs from execution output");
            native_job = std::make_unique<NativeJobExecution>(native_job_compilation, active_plan, outputs, history);
        }
        dag_graph = [&] { StartupTrace timing("master","execution.dag_create");
            return std::make_unique<DAGScheduler>(active_plan, *outputs, history); }();
        auto &dag = *dag_graph;
        DAGScheduler::Callbacks dag_callbacks;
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
        uint64_t local_proposal_sequence = 0;
        auto &proposal_sequence = domain ? domain->proposal_sequence_ : local_proposal_sequence;
        const auto admit_adaptive_candidate = [&](const AdaptivePlanRevision &candidate, auto &candidate_bases) {
            check_cancelled();
            for (const auto stage_id : candidate.revised_stages) {
                const auto revised = std::find_if(candidate.plan().stages.begin(), candidate.plan().stages.end(),
                    [&](const auto &stage) { return stage.id == stage_id; });
                check(revised != candidate.plan().stages.end(), "adaptive revised stage missing");
                if (!detail::admit_adaptive_stage(*revised, query, candidate_bases,
                        [&](uint32_t id, uint32_t variant) { return candidate.snapshot->task_base(id, variant); },
                        [&](const TaskSpec &spec) { return task_scheduler->supports_task(spec); }))
                    return false;
            }
            return true;
        };
        const auto install_adaptive_candidate = [&](AdaptivePlanState::PreparedRevision prepared, auto &candidate_bases,
                const AdaptivePlanState::CurrentMaterialization &current_sources,
                std::shared_ptr<const NativeJobCompilation> compilation = {},
                detail::SourceProposalTrace *trace = nullptr) {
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
                    // A safe candidate refusal must precede the DAG's install
                    // boundary: exceptions inside that boundary are fail-stop.
                    if (installation.proof().graph_replacement()) {
                        const bool abort = graph_install_abort_check && graph_install_abort_check(installation.proof());
                        check_cancelled();
                        if (abort) throw AbortBeforeGraphWrite{};
                    }
                    if (trace) {
                        trace->step = "install";
                        trace->installation = "unknown";
                    }
                    detail::install_adaptive_objects([&] {
                        if (installation.proof().graph_replacement()) {
                            outputs->replace_unstarted_graph(installation.proof(), decision.revised_stages);
                        } else outputs->replace_unstarted_tasks(next_plan->plan(), decision.revised_stages, &installation.proof());
                    }, [&] {
                        if (job_installation) native_job->install_plan(std::move(*job_installation));
                    }, [&](const auto &install_outputs) {
                        if (installation.proof().graph_replacement()) {
                            dag.replace_unstarted_graph(installation.proof(), decision.revised_stages, install_outputs);
                            checked_stages.clear();
                            for (auto it=candidate_bases.begin();it!=candidate_bases.end();) {
                                if(std::find(decision.retired_stages.begin(),decision.retired_stages.end(),it->first.first)!=decision.retired_stages.end())
                                    it=candidate_bases.erase(it);
                                else ++it;
                            }
                        } else dag.replace_unstarted_tasks(next_plan, decision.revised_stages, install_outputs);
                    }, [&] {
                        for (auto stage : decision.revised_stages) checked_stages.erase(stage);
                        for (auto stage : decision.retired_stages) checked_stages.erase(stage);
                        active_plan.swap(next_plan);
                        task_bases.swap(candidate_bases);
                    });
                }, current_sources);
            } catch (const AbortBeforeGraphWrite &) {
                return false;
            }
            return true;
        };
        dag_callbacks.prepare = [&](uint32_t id) {
            // A cache fill has already admitted the exact result partition domain.
            // Keep it fixed while the ordinary DAG handles selected-output recovery.
            if (!options.aqe_enabled || cache_fill) return;
            if (native_job_compilation && (native_job_compilation->action == NativeJobCompilation::Action::ExchangePreparation ||
                    native_job_compilation->source_plan_selected)) return;
            if (table_mode) return;
            if (source_controls_replanning) {
                if (!checked_stages.insert(id).second) return;
                uint32_t parallelism;
                parallelism = task_scheduler->default_parallelism();
                for (size_t turn = 0; turn < 64; ++turn) {
                    const auto base = active_plan;
                    auto candidate = materialization_observer->prepare_source_revision(base, id, parallelism);
                    check(active_plan == base, "source controller changed installed EP during candidate preparation");
                    if (!candidate) return; // This query never falls through to native rule selection.
                    check(candidate->decision.rule == AdaptiveRule::SourceReplan || candidate->decision.consumer_stage == id,
                        "source read candidate targets a foreign consumer Stage");
                    const auto consumer = candidate->decision.consumer_stage;
                    const auto proposed = candidate->decision.snapshot;
                    const bool graph_replacement = candidate->decision.rule == AdaptiveRule::SourceReplan;
                    const auto candidate_job = candidate->native_job;
                    size_t tasks_before = 0;
                    const auto apply = [&](detail::SourceProposalTrace *trace) {
                        if (trace) {
                            const auto broadcasts = [](const ExecutionPlanSnapshot &snapshot) {
                                for (const auto &stage : snapshot.plan().stages)
                                    for (const auto &exchange : stage.exchanges)
                                        if (exchange.kind == ExchangeKind::Broadcast) return true;
                                return false;
                            };
                            trace->adds_broadcast = proposed && !broadcasts(*base) && broadcasts(*proposed);
                            if (!trace->adds_broadcast) trace->review.reason = "no_new_broadcast";
                        }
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
                        auto prepared = adaptive_state->prepare_source_revision(std::move(*candidate), selected,
                            [&](const AdaptivePlanRevision &revision) {
                                auto worker = [&] { return admit_adaptive_candidate(revision, candidate_bases); };
                                auto source = [&] {
                                    return materialization_observer->validate_source_revision(base, revision.snapshot,
                                        trace && trace->adds_broadcast ? &trace->review : nullptr);
                                };
                                return trace ? trace->check_admission(worker, source) : worker() && source();
                            }, trace ? &trace->admission : nullptr);
                        if (trace) trace->step = "before_install";
                        tasks_before = find_stage(id).tasks.size();
                        const bool accepted = prepared &&
                            install_adaptive_candidate(std::move(*prepared), candidate_bases, selected, candidate_job, trace);
                        if (trace) trace->begin_receipt(prepared.has_value(), accepted);
                        materialization_observer->finish_source_revision(base, proposed, accepted);
                        if (trace) {
                            trace->receipt = true;
                            trace->step = "verify";
                        }
                        check(active_plan == (accepted ? proposed : base), "source outcome callback changed installed EP");
                        if (trace) trace->step = "settled";
                        return accepted;
                    };
                    const bool installed = detail::observe_source_proposal(
                        graph_replacement && lemo_query_trace_enabled(), proposal_sequence, apply,
                        [&](const detail::SourceProposalTrace &trace, const char *status) {
                            LogRecord record("master", "aqe", "DEBUG", "adaptive_source_proposal");
                            record.context(query_context()).field("stage_id", id).field("consumer_stage", consumer)
                                .field("proposal_seq", trace.sequence).field("base_sha256", base->sha256())
                                .field("plan_sha256", proposed ? proposed->sha256() : "")
                                .field("adds_broadcast", trace.adds_broadcast)
                                .field("review", trace.review.decision).field("review_reason", trace.review.reason)
                                .field("review_us", trace.review.elapsed_us).field("installation", trace.installation)
                                .field("receipt_completed", trace.receipt).field("status", status)
                                .field("step", trace.step).field("reason", trace.reason ? trace.reason : "none");
                            if (trace.review.probe.buckets && trace.review.build.buckets) {
                                std::ostringstream threshold;
                                threshold << std::setprecision(std::numeric_limits<double>::max_digits10)
                                          << trace.review.threshold;
                                record.field("a15", threshold.str());
                                record.field("probe_stage", trace.review.probe.stage);
                                record.field("probe_port", trace.review.probe.port);
                                record.field("probe_generation", trace.review.probe.generation);
                                record.field("probe_nonempty", trace.review.probe.nonempty);
                                record.field("probe_buckets", trace.review.probe.buckets);
                                record.field("build_stage", trace.review.build.stage);
                                record.field("build_port", trace.review.build.port);
                                record.field("build_generation", trace.review.build.generation);
                                record.field("build_nonempty", trace.review.build.nonempty);
                                record.field("build_buckets", trace.review.build.buckets);
                            }
                            diagnostics->events.append(std::move(record));
                        });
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
            parallelism = task_scheduler->default_parallelism();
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
                    case AdaptiveRule::LocalRead: rule="local_read";break;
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
            auto prepared=adaptive_state->prepare_revision(plan(),id,*materialized,secondary,adaptive_rules,&choice,
                physical_plan.get(),[&](const AdaptivePlanRevision &candidate) {
                    return admit_adaptive_candidate(candidate, candidate_bases);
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
                if(domain && std::none_of(plan().stages.begin(),plan().stages.end(),[&](const auto &stage){return stage.id==identity.stage_id;})) {
                    outputs->invalidate(identity);continue;
                }
                if (dag.output_lost(identity, *task_scheduler, dag_callbacks, "Worker instance lost; output revoked"))
                    affected.insert(identity.stage_id);
            }
            return std::vector<uint32_t>(affected.begin(), affected.end());
        };
        if(domain) {
            // initialize() refreshed membership before this Job registered any
            // TaskSet. Revoke known-lost selections before a cache-hit Stage can
            // complete or its consumers can submit requests.
            std::vector<SchedulingWorker> lost;
            for(const auto &node:task_scheduler->worker_snapshot())
                if(node.outputs_lost)lost.push_back(node.descriptor());
            for(const auto &worker:lost)dag_callbacks.worker_lost(worker);
        }
        if (!exchange_preparation_roots.empty()) {
            check(preparation_job && domain && native_job &&
                native_job_compilation->action == NativeJobCompilation::Action::ExchangePreparation,
                "Exchange preparation requires its SQL-owned native action");
            dag.run_exchanges(*task_scheduler, dag_callbacks, exchange_preparation_roots);
            PreparedExchangeOutputs receipt;
            receipt.definition = active_plan;
            receipt.default_parallelism = task_scheduler->default_parallelism();
            receipt.outputs.reserve(exchange_preparation_roots.size());
            for (auto id : exchange_preparation_roots) {
                auto current = outputs->materialization_snapshot(id);
                check(current && current->generation,
                    "Exchange preparation has no complete selected output");
                receipt.outputs.push_back(std::move(current));
            }
            {
                std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
                check_cancelled();
                terminal = true;
            }
            native_job->exchanges_prepared(receipt);
            prepared_exchanges = std::move(receipt);
            return {};
        }
        dag.run(*task_scheduler, dag_callbacks);

        if (cache_fill) {
            const auto &stage = find_stage(plan().result_stage);
            check(!native_job && !table_mode && !remote_result && outputs->missing(stage.id).empty() &&
                outputs->materialization(stage.id), "cache fill requires a complete ordinary result stage");
            master_detail::DiskCacheFill fill(*cache_fill,stage,plan().result_port,std::max(3000,options.rpc_timeout_ms));
            const auto stop = CancellationContext([this] {check_cancelled();}).with(result_cancellation.token());
            const bool ready = fill.publish(outputs->completed(stage.id),stop);
            {
                std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
                check_cancelled();
                terminal = true;
                cache_fill_ready = ready && fill.complete();
            }
            return {};
        }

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

        if (native_job) {
            if (table_mode) native_job->prepare_table_result(active_plan);
            else native_job->prepare_result(active_plan, outputs->materialization_snapshot(plan().result_stage));
        }
        const auto &result_stage = find_stage(plan().result_stage);
        // Spark collect preserves RDD partition order even without an explicit
        // Sort. Native result Jobs therefore concatenate selected partition
        // files in their Task order; parallel Parquet scans can reorder them.
        const bool ordered_result=bool(native_job) || (result_stage.native_fragment->range && result_stage.native_fragment->range->role==NativeRangeRole::Sort && result_stage.native_fragment->partitioning.scope==NativePartitionScope::RangeSort);
        const auto output = table_mode ? finish_table(results) : result_stage.tasks.empty() ?
            finish_empty(result_stage, plan().result_port) : (remote_result ? finish_remote_partitioned() : finish(result_files,ordered_result));
        // Publication has won cancellation. Listener/action failures are a
        // separate result and cannot revoke the committed execution outcome.
        if (native_job) {
            if (table_mode) native_job->table_handed_off();
            else native_job->published(remote_result ? remote_result_receipt : local_result_receipt, remote_result);
        }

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
    void cleanup(bool close_domain = false) noexcept {
        if(domain && domain->closed_) return;
        StartupTrace cleanup_timing("master", "result.cleanup");
        // Resource cleanup cannot change an already published result or query error.

        try {
            // If detaching fails, do not delete resources still reachable by
            // scheduler callbacks. Cleanup must not replace the query outcome.
            task_scheduler->detach();
            if (native_job) native_job->close(execution_error);
            dag_graph.reset();
            if(domain)domain->active_=false;
            if(domain && preparation_job && !execution_error && !close_domain) {
                // The Job is fenced, but its SQL still owns the selected
                // Shuffle files and Worker scopes. Native listeners are closed
                // above; later Jobs use the same Attempt allocator and tracker.
                {std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);final_executor.reset();}
                local_execution_drained=true;
                // A read lifecycle can request Worker CloseQuery after local
                // drain. The next Job still uses this same Worker query ID.
                return;
            }
            if(domain && !outputs)outputs=domain->outputs_;
            if (outputs) outputs->retire();
            AsyncLogFile log=domain ? diagnostics->events : AsyncLogFile(job/"cleanup.log");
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
            const auto observe_close = [&](const auto &node,bool closed,std::exception_ptr error) {
                try {
                    // Draining/unknown closes retain Registry's original ledger.
                    if(error)std::rethrow_exception(error);
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "INFO", "worker_query_close")
                        .field("message", "").context(worker_context(node)).field("state", closed ? "closed" : "draining"));});
                } catch (const std::exception &error) {
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "worker_query_close_unconfirmed")
                        .field("message", error.what()).context(worker_context(node)));});
                } catch (...) {
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "worker_query_close_unconfirmed")
                        .field("message", "unknown close failure").context(worker_context(node)));});
                }
                try {
                    if (scheduling.finish_query) scheduling.finish_query(node,query,closed);
                } catch (const std::exception &error) {
                    // This registration's ledger remains unconfirmed. Continue
                    // closing other Workers and draining local file readers.
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "worker_resource_cleanup_unconfirmed")
                        .field("message", error.what()).context(worker_context(node)));});
                } catch (...) {
                    capture_log([&] {log.append(LogRecord("master", "coordinator", "WARN", "worker_resource_cleanup_unconfirmed")
                        .field("message", "unknown cleanup handoff failure").context(worker_context(node)));});
                }
            };
            {
                StartupTrace timing("master", "result.close_workers");
                task_scheduler->close_queries(task_scheduler->cleanup_workers(), observe_close);
            }
            {
                std::lock_guard<SchedulingMutex<std::mutex>> lock(terminal_mutex);
                final_executor.reset();
            }
            local_execution_drained = true;
            if(lifecycle && !(domain && preparation_job))lifecycle->local_drained();
            if (outputs) outputs->release();
            if(domain) {
                domain->closed_=true;
                domain->drain_preparation_reads();
                if(outputs)outputs->retire_diagnostics(domain->diagnostics_directory_);
            }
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
                return NetworkClient(file.owner,master_detail::remote_result_rpc_timeout_ms)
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
    std::shared_ptr<SqlExecutionDomain> domain, bool preparation_job)
    : impl_(std::make_unique<Impl>(std::move(job), options, std::move(scheduling), std::move(scheduler),
          std::move(diagnostic_spool), std::move(history), std::move(domain), preparation_job)) {}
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
    if (impl_->domain && impl_->preparation_job)
        impl_->domain->preparation_reads_.push_back(lifecycle);
    impl_->lifecycle=std::move(lifecycle);
}
NetworkCoordinator::~NetworkCoordinator() = default;
void NetworkCoordinator::finish_shared_execution() noexcept {
    if(impl_->domain)impl_->cleanup(true);
}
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
        try { std::rethrow_exception(impl_->execution_error); }
        catch (const CachePartitionUnavailable &loss) {
            const auto generation = impl_->cache_read_generations.find(loss.generation);
            if (loss.dispatched && generation != impl_->cache_read_generations.end() &&
                loss.partition < generation->second->partition_count())
                generation->second->retire_failed_read();
        } catch (...) {}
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
    if (!plan.cache_generations.empty()) {
        auto copy = plan;
        return execute_result(std::move(copy).bind_execution(query_id()),delivery);
    }
    check(!plan.native_job || plan.native_job->action != NativeJobCompilation::Action::ExchangePreparation,
        "Exchange preparation cannot enter result publication");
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
    check(!definition.native_job || definition.native_job->action != NativeJobCompilation::Action::ExchangePreparation,
        "Exchange preparation cannot enter result publication");
    Impl::CacheReadBindings cache_reads(*impl_, definition.cache_generations);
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
PreparedExchangeOutputs NetworkCoordinator::execute_exchanges(QueryExecutionDefinition definition) {
    check(definition.plan && definition.native_job &&
        definition.native_job->action == NativeJobCompilation::Action::ExchangePreparation &&
        !definition.result_action_factory && !definition.adaptive_controller &&
        !definition.native_job->preparation_stages.empty(), "missing native Exchange preparation action");
    check(impl_->domain && impl_->preparation_job && !impl_->table_mode,
        "Exchange preparation requires its retained SQL execution domain");
    Impl::CacheReadBindings cache_reads(*impl_, definition.cache_generations);
    impl_->exchange_preparation_roots = std::set<uint32_t>(definition.native_job->preparation_stages.begin(),
        definition.native_job->preparation_stages.end());
    check(impl_->exchange_preparation_roots.size() == definition.native_job->preparation_stages.size(),
        "Exchange preparation repeats a target");
    impl_->native_job_compilation = std::move(definition.native_job);
    impl_->physical_plan = std::move(definition.adaptive);
    impl_->preparation_factory = std::move(definition.preparation);
    struct Release {
        Impl &impl;
        ~Release() { impl.native_job_compilation.reset(); impl.physical_plan.reset(); impl.preparation_factory = {}; }
    } release{*impl_};
    run(definition.plan->plan(), definition.plan);
    check(impl_->prepared_exchanges.definition &&
        impl_->prepared_exchanges.outputs.size() == impl_->exchange_preparation_roots.size(),
        "Exchange action returned without its selected outputs");
    return std::move(impl_->prepared_exchanges);
}
bool NetworkCoordinator::execute_cache_fill(std::shared_ptr<const ExecutionPlanSnapshot> definition,
        DiskCacheGeneration &cache, const std::vector<std::shared_ptr<const DiskCacheGeneration>> &inputs) {
    check(definition && !impl_->used && !impl_->table_mode && !impl_->remote_result,
        "cache fill requires an unused read coordinator");
    Impl::CacheReadBindings cache_reads(*impl_, inputs);
    const auto &plan = definition->plan();
    const auto stage = std::find_if(plan.stages.begin(),plan.stages.end(),
        [&](const auto &candidate) { return candidate.id == plan.result_stage; });
    check(stage != plan.stages.end(),"cache fill definition has no result stage");
    master_detail::DiskCacheFill admission(cache,*stage,plan.result_port,std::max(3000,impl_->options.rpc_timeout_ms));
    if (!admission.begin()) return false;
    impl_->cache_fill = &cache;
    struct Reset {
        Impl &impl;
        ~Reset() { impl.cache_fill = nullptr; }
    } reset{*impl_};
    const auto retire = [&] {
        try { (void)cache.release(); } catch (...) {}
    };
    try {
        run(definition->plan(),definition);
    } catch (...) {
        retire();
        throw;
    }
    if (!impl_->cache_fill_ready) retire();
    return impl_->cache_fill_ready;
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
std::vector<ResultManifest> NetworkCoordinator::execute_table(QueryExecutionDefinition definition) {
    check(bool(definition.plan),"missing table execution definition");
    check(!definition.adaptive && !definition.preparation && !definition.result_action_factory &&
        !definition.adaptive_controller,"table execution cannot acquire a query-result action");
    impl_->native_job_compilation=std::move(definition.native_job);
    struct ReleaseNativeJob {
        std::shared_ptr<const NativeJobCompilation> &value;
        ~ReleaseNativeJob(){value.reset();}
    } release{impl_->native_job_compilation};
    return execute_table(std::move(definition.plan));
}
bool NetworkCoordinator::confirm_table_execution_drained() const {
    if (!impl_->table_mode || !impl_->local_execution_drained) return false;
    using Clock = std::chrono::steady_clock;
    // An idle WebHDFS transfer may spend about a second before its next
    // libcurl cancellation callback. Leave time for the Worker to acknowledge closure.
    const auto deadline = Clock::now() + std::chrono::seconds(3);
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
ShuffleOutputState NetworkCoordinator::check_shuffle_output(const ShuffleBlockIdentity &block) const {
    impl_->check_cancelled();
    return impl_->shuffle_metadata.check_output(block);
}
ShuffleMetadataPage NetworkCoordinator::shuffle_metadata(const ShuffleMetadataRequest &request) const {
    impl_->check_cancelled();
    return impl_->shuffle_metadata.page(request);
}
const std::string &NetworkCoordinator::query_id() const { return impl_->query; }
bool NetworkCoordinator::adaptive_replanning_enabled() const { return impl_->options.aqe_enabled; }
uint32_t NetworkCoordinator::adaptive_default_parallelism() const {
    return impl_->task_scheduler->default_parallelism();
}
const std::vector<RemoteAttempt> &NetworkCoordinator::attempts() const { return impl_->task_scheduler->attempts(); }
} // namespace lemo
