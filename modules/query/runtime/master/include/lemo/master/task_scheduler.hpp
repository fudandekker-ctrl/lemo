#pragma once
#include "lemo/master/scheduling.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include "lemo/master/task_set_manager.hpp"
#include "lemo/master/async_work.hpp"
#include "lemo/master/dispatch_budget.hpp"
#include "lemo/cluster/scheduling_signal.hpp"
#include <algorithm>
#include <map>
#include <memory>
#include <set>
#include <tuple>
#include <unordered_map>

namespace lemo {
// Prepared data has been validated but is not selected until the scheduler
// selects the owned in-memory request under the current registration fence.
// Digests remain owned by the independent read phase, never rewritten here.
struct PreparedTaskResult {
    std::function<void()> selected;
    // Optional Master-local completion receipt. Empty Shuffle bucket proofs
    // already belong to the selected output, while DAG events need its identity
    // and row/byte totals.
    std::optional<ResultManifest> compact_receipt = {};
    // Optimistically prepared observability state. False means another
    // completion/reset changed its inputs; reprepare on the result pool.
    std::function<bool()> before_selected;
    // When supplied, only this part of confirmation depends on mutable
    // completion state. Run on the result pool, including the first time.
    std::function<std::function<bool()>(const RemoteTask &, const ResultManifest &)> prepare_metrics = {};
};
struct NetworkSchedulingCallbacks {
    std::function<void()> check_cancelled;
    std::function<std::shared_ptr<void>(std::function<void()>)> subscribe_execution;
    // Selection fence when the nonblocking select_fenced hook is absent.
    // Dispatch uses acquire_dispatch and retains its lease through the reply.
    std::function<void(const std::function<void()> &)> submit_fenced;
    // Async sends retain this lease until their response callback completes.
    std::function<std::shared_ptr<void>()> acquire_dispatch;
    // Independent producer stage, before Worker reservation. No target/session
    // or Attempt-dependent values may be bound by this hook.
    std::function<RemoteTask(RemoteTask)> prepare_task;
    // Production preparation can retain exact normalization evidence. Custom
    // prepare_task callbacks take precedence and keep the original full send path.
    std::function<CheckedRemoteTaskSnapshot(RemoteTask)> prepare_snapshot;
    std::function<void(const RemoteAttempt &)> event;
    // Nonblocking cancellation fence for selection on the control thread.
    // false means the outcome lock is busy; retry the same candidate.
    std::function<bool(const std::function<void()> &)> select_fenced;
    // Query-specific immutable capability checks, after reservation and before
    // request preparation/submission. Managed queries run this on the I/O pool.
    std::function<void(const RemoteTask &, const SchedulingWorker &)> validate_worker;
    // A previous Worker is supplied only after its definitive busy rejection.
    std::function<void(const RemoteTask &, const SchedulingWorker &,
                       const std::optional<SchedulingWorker> &)> admit_attempt;
    // Required result pipeline: independent reads precede query-serial
    // confirmation. Neither phase may select an Attempt itself.
    std::function<std::vector<std::string>(const RemoteTask &, const SchedulingWorker &, const ResultManifest &)> read_result;
    // Optional combined success read, admitted by the same result budget.
    std::function<TaskResultMetadata(const RemoteTask &,const SchedulingWorker &,const CancellationContext &)> read_task_result;
    std::function<PreparedTaskResult(const RemoteTask &, const SchedulingWorker &, const ResultManifest &,
        const std::vector<std::string> &)> confirm_result;
};

class TaskSchedulerImpl;
struct SharedResourceOffers;
// Query-scoped identities, callbacks and event mailbox. All scheduling state is
// protected by the owning TaskSchedulerImpl state lock; queries have no separate
// scheduling mutex. Managed queries are advanced by that owner, not their callers.
// Test backends use this same master-owned context and event-driven path.
class TaskSchedulerQuery : public std::enable_shared_from_this<TaskSchedulerQuery> {
public:
    // Explicit DAG/output handoff. The owner marks this query unavailable for
    // advancement/placement while its DAG prepares or applies events outside the
    // scheduling lock. Other queries remain schedulable. Nested access is legal.
    class DagAccess {
    public:
        DagAccess(DagAccess &&) noexcept = default;
        DagAccess(const DagAccess &) = delete;
        DagAccess &operator=(const DagAccess &) = delete;
        ~DagAccess();
    private:
        friend class TaskSchedulerQuery;
        explicit DagAccess(std::shared_ptr<TaskSchedulerQuery>);
        std::shared_ptr<TaskSchedulerQuery> query_;
    };
    DagAccess access_dag() { return DagAccess(shared_from_this()); }
    uint32_t max_consecutive_stage_attempts() const { return options_.max_consecutive_stage_attempts; }
    uint32_t max_stage_attempts() const {
        return std::max(options_.max_stage_attempts, options_.max_consecutive_stage_attempts);
    }
    bool supports_task(const TaskSpec &spec);
    uint32_t default_parallelism();
    std::vector<SchedulingNode> worker_snapshot();
    void initialize();
    // Only after detach has fenced and drained the preceding Job. Preserve
    // Attempt/round allocation, Worker ownership and backend membership.
    void rebind_job(NetworkSchedulingCallbacks);
    uint64_t last_stage_round(uint32_t stage);
    uint64_t submit_tasks(StageExecutionIdentity execution, std::vector<RemoteTask> requests,
        std::function<RemoteTask(const TaskIdentity &)> materialize = {});
    std::vector<TaskSetEvent> poll(); // Nonblocking observation, also requests a control turn.
    std::vector<TaskSetEvent> wait_events(std::chrono::steady_clock::time_point until =
        std::chrono::steady_clock::time_point::max());
    void acknowledge_events();
    std::vector<SchedulingWorker> take_worker_losses();
    ~TaskSchedulerQuery();
    // Read-only references require a quiescent/detached context. Active state
    // access must hold lock_state(); the Coordinator reads these after cleanup.
    const std::vector<SchedulingNode> &workers() const { return backend_->workers(); }
    // Caller holds lock_state() (or owns a quiescent Query). Capability only:
    // occupied slots do not disqualify a compatible live registration.
    bool supports_task_locked(const TaskSpec &spec) const;
    // Live schedulable capacity, including occupied slots; caller holds lock_state().
    uint32_t default_parallelism_locked() const;
    const std::vector<RemoteAttempt> &attempts() const { return history_; }
    void invalidate(const TaskIdentity &identity, const std::string &detail);
    // Fence selections and retire in-flight work for superseded Stage rounds.
    void retire_stages(const std::set<uint32_t> &stages);
    void abandon(bool cancelled);
    // Cleanup remains available after cancellation/retirement. Coordinator owns
    // retries and reports confirmation to the authoritative resource ledger.
    bool close_query(size_t worker);
    bool close_query(const SchedulingWorker &worker);
    // After detach: bounded first-close fanout, independent of user cancellation.
    // Observer runs on this caller only; false/error remains Registry-owned.
    // Drains every accepted call before returning or propagating observer errors.
    void close_queries(std::vector<SchedulingWorker> workers,
        const std::function<void(const SchedulingWorker &,bool,std::exception_ptr)> &observer);
    // Exact registrations that acquired a reservation, including unknown sends.
    // Owned descriptors survive Backend member compaction. Read after detach.
    std::vector<SchedulingWorker> cleanup_workers() const;
    // Short state transactions only. Never hold across DAG preparation, I/O,
    // callback joins or waits: this is the master-wide scheduling lock.
    std::unique_lock<SchedulingMutex<std::recursive_mutex>> lock_state() { return std::unique_lock<SchedulingMutex<std::recursive_mutex>>(*state_mutex_); }
    // Withdraw pending readiness, stop central advancement and join in-flight callback/I/O work
    // before the Coordinator releases outputs or callback owners.
    void detach();
    struct WorkStats { uint64_t task_steps = 0, maximum_turn_steps = 0; };
    WorkStats work_stats() { auto lock = lock_state(); return work_stats_; }
private:
    friend class TaskSchedulerImpl;
    struct WaitSample {
        uint32_t stage, task;
        uint64_t round, bytes;
        bool preparation;
        std::optional<PlacementObservation> placement;
        uint64_t age_ms = 0;
    };
    struct OfferSample {
        size_t workers, available, free;
        std::chrono::steady_clock::time_point at;
    };
    struct PipelineSnapshot {
        size_t unprepared = 0, preparing = 0, ready = 0, tasksets = 0;
        bool truncated = false;
        bool waits_truncated = false, dag_handoff = false, stopped = false;
        std::vector<WaitSample> waits;
        std::optional<OfferSample> offers;
    };
    std::optional<PipelineSnapshot> pipeline_snapshot(size_t task_set_limit);

    friend struct test::BatchFinalizationProbe;
    friend struct test::ResultProgressProbe;
    TaskSchedulerQuery(std::string query, NetworkOptions options,
        SchedulingHooks resources, NetworkSchedulingCallbacks callbacks,
        std::unique_ptr<SchedulerBackend> backend,
        std::shared_ptr<SchedulingMutex<std::recursive_mutex>> state_mutex);

    std::vector<TaskSetEvent> advance();
    void drain_work();
    std::vector<uint32_t> active_occupancy() const;
    std::vector<SchedulingCandidate> resource_candidates(const std::vector<uint32_t> &occupied) const;
    bool has_pending() const;
    bool can_place() const;
    void reclaim_retired_workers();
    void resource_offers(SharedResourceOffers *shared = nullptr);
    void announce_pending();
    void withdraw(TaskSetManager &manager);
    void cancel_results_and_withdraw(TaskSetManager &manager);
    void wait_for_result(TaskSetManager &manager, size_t index, bool confirm);
    void cancel_result_wait(TaskSetManager &manager, size_t index, bool confirm);
    void clear_result_waiters(TaskSetManager &manager);
    void wake_result_waiters();
    friend class TaskSetManager;
    void record(size_t index, const std::string &state, const std::string &detail = {},
        std::optional<TaskFailure> failure = {});
    bool receive_task_status(const SchedulingWorker &worker,const TaskStatusUpdate &update);
    bool post_task_status(const SchedulingWorker &worker,const TaskStatusUpdate &update);
    void consume_task_status();
    bool uses_task_status_updates(size_t worker) const;
    const TaskStatusUpdate *task_status_notice(size_t worker,const TaskIdentity &identity) const;
    struct PushedStatus { SchedulingWorker worker;TaskStatusUpdate update; };
    std::map<std::string,PushedStatus> pushed_status_;
    std::mutex status_mutex_, detach_mutex_;
    bool accepting_status_ = true;
    std::map<std::string,PushedStatus> status_inbox_;
    std::string query_;
    bool initialized_ = false, stopped_ = false;
    NetworkOptions options_;
    SchedulingHooks scheduling_;
    NetworkSchedulingCallbacks callbacks_;
    std::unique_ptr<SchedulerBackend> backend_;
    std::set<std::tuple<std::string, std::string, std::string>> reported_worker_losses_;
    std::vector<SchedulingWorker> worker_losses_;
    std::map<std::tuple<std::string, std::string, std::string>, SchedulingWorker> cleanup_workers_;
    uint64_t next_task_set_ = 0;
    uint64_t advance_cursor_ = 0;
    bool admitting_ = false;
    size_t turn_budget_ = 256;
    std::map<uint32_t, uint64_t> latest_round_;
    std::map<uint64_t, std::shared_ptr<TaskSetManager>> task_sets_;
    std::vector<RemoteAttempt> history_;
    std::unordered_map<std::string, size_t> history_index_;
    struct AttemptLocation { TaskSetManager *manager; size_t index; };
    std::unordered_map<std::string, AttemptLocation> attempt_locations_;
    // Identity allocation never doubles as a failure budget.
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt_;
    // Shared ownership keeps the lock valid for detached query handles after
    // the TaskSchedulerImpl has stopped; it is not a query-local authority.
    std::shared_ptr<SchedulingMutex<std::recursive_mutex>> state_mutex_;
    size_t dag_access_ = 0;
    std::shared_ptr<SchedulingEvent> dag_wake_ = std::make_shared<SchedulingEvent>();
    std::shared_ptr<std::atomic<bool>> ready_ = std::make_shared<std::atomic<bool>>(true);
    // Only execution notifications advance this generation. Resource offers
    // and ordinary host wakes must not shorten an admission backoff.
    std::shared_ptr<std::atomic<uint64_t>> execution_epoch_ = std::make_shared<std::atomic<uint64_t>>(0);
    std::shared_ptr<void> resource_subscription_, execution_subscription_;
    bool dag_handoff_pending_ = false;
    std::optional<OfferSample> diagnostic_offers_;
    std::chrono::steady_clock::time_point next_wake_ = std::chrono::steady_clock::time_point::max();
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> task_failures_;
    bool detached_ = false;
    AsyncWorkPool *transport_pool_ = nullptr, *result_pool_ = nullptr;
    AsyncWorkPool *preparation_pool_ = nullptr, *sender_pool_ = nullptr;
    std::shared_ptr<AsyncWorkPool> cleanup_pool_;
    DispatchBudget *dispatch_budget_ = nullptr;
    std::function<void()> wake_scheduler_;
    bool validation_busy_ = false;
    static constexpr size_t result_read_limit_ = 2;
    size_t result_reads_ = 0;
    // Control-owner-only, at most one entry per Task/phase. Entries are removed
    // before the owning manager is erased; background completions never use them.
    TaskSetManager::ResultWaitQueue result_read_waiters_, result_confirm_waiters_;
    bool result_pool_blocked_ = false;
    std::vector<std::future<void>> background_;
    std::vector<std::future<RemoteStatus>> background_rpc_;
    std::exception_ptr failure_;
    std::vector<TaskSetEvent> delivered_;
    std::vector<SchedulingWorker> returned_losses_;
    WorkStats work_stats_;
};

// Master-wide owner of all active query TaskSets. A single control thread applies
// transitions; bounded I/O/result pools return replies without changing state.
// One state lock serializes admission, transitions and complete offer rounds.
// DAG preparation and I/O run outside it; explicit DAG handoffs gate only their query.
class TaskSchedulerImpl {
public:
    explicit TaskSchedulerImpl(DispatchPipelineLimits limits = {});
    ~TaskSchedulerImpl();
    // Observes the actual master control-thread scope; no thread registry,
    // task state or lifetime ownership is created by this query.
    static bool is_current_scheduler_thread() noexcept;
    std::shared_ptr<TaskSchedulerQuery> create_query(std::string query,
        NetworkOptions options, SchedulingHooks resources, NetworkSchedulingCallbacks callbacks,
        std::unique_ptr<SchedulerBackend> backend = {});
    void status_updates(const SchedulingWorker &worker,const std::vector<TaskStatusUpdate> &updates);
    // Bounded, best-effort snapshots; no callbacks, admission or blocking locks.
    std::string diagnostics();
private:
    struct WakeSignal {
        SchedulingEvent event;
        std::atomic<bool> all{false};
        void notify() { event.notify(); }
        void notify_all_queries() { all.store(true); event.notify(); }
    };
    void run();
    // Shared by queued closures: notification remains safe during pool drain.
    std::shared_ptr<WakeSignal> signal_ = std::make_shared<WakeSignal>();
    DispatchBudget dispatch_budget_;
    AsyncWorkPool preparations_, senders_;
    AsyncWorkPool transport_{8}, results_{4};
    // Shared, bounded cleanup execution; retained by detached query handles.
    std::shared_ptr<AsyncWorkPool> cleanup_pool_ = std::make_shared<AsyncWorkPool>(4,64);
    std::shared_ptr<SchedulingMutex<std::recursive_mutex>> state_mutex_ =
        std::make_shared<SchedulingMutex<std::recursive_mutex>>();
    std::mutex mutex_; // query-handle registry only; never held while taking state_mutex_
    bool stopping_ = false;
    std::vector<std::weak_ptr<TaskSchedulerQuery>> queries_;
    std::map<std::string, std::weak_ptr<TaskSchedulerQuery>> query_index_;
    std::thread control_;
};
} // namespace lemo
