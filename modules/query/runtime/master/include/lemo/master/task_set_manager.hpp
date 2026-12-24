#pragma once
#include "lemo/master/scheduling.hpp"
#include "lemo/common/cancellation.hpp"
#include <chrono>
#include <future>
#include <memory>
#include <deque>
#include <map>
#include <list>
#include <mutex>

namespace lemo {
namespace test { struct BatchFinalizationProbe; struct ResultProgressProbe; }
class TaskSchedulerQuery;
struct PreparedTaskResult;
// Spark TaskSetManager subset: one Stage Attempt owns partition attempts.
// FetchFailed makes the manager a zombie; it retires only its own in-flight
// work and can never publish a late result into a replacement Stage Attempt.
class TaskSetManager {
public:
    struct ResultWaiter { TaskSetManager *manager; size_t index; uint32_t attempt; bool notified = false; };
    using ResultWaitQueue = std::list<ResultWaiter>;
    struct PreparedTask {
        RemoteTask request;
        std::shared_ptr<const RemoteTask> snapshot;
        std::shared_ptr<const CheckedRemoteTaskSnapshot> checked;
    };
    struct StartedSubmit { std::shared_ptr<const RemoteTask> snapshot; std::future<int> reply; };
    struct CandidateOutput {
        ResultManifest manifest;
        uint64_t observation_sequence = 0;
        // Filled on admission or after the legacy read returns. Immutable
        // through confirmation, including retries after a metric conflict.
        std::optional<std::vector<std::string>> output_hashes = {};
    };
    struct Task {
        uint32_t tries = 0, failures = 0;
        size_t node = 0, history_index = 0;
        bool active = false, submitted = false, cancel_sent = false;
        bool fetch_failure_reported = false;
        // A definite no-admission reply may rebind this still-unexecuted
        // Attempt; its original admission deadline and retry budget remain.
        bool reselecting = false;
        bool permit_retry_used = false;
        std::optional<uint64_t> permit_wait;
        std::optional<SchedulingWorker> rejected_worker;
        bool submission_started = false; // true until a definite no-admission reply
        bool submission_unknown = false; // retain identity until terminal reconciliation
        std::chrono::steady_clock::time_point next_submit, next_status, deadline;
        std::chrono::steady_clock::time_point waiting_since = std::chrono::steady_clock::now();
        std::optional<std::chrono::steady_clock::time_point> balance_wait_until;
        std::optional<ResultManifest> selected;
        std::future<PreparedTask> producing;
        std::future<StartedSubmit> starting;
        std::shared_ptr<const RemoteTask> prepared_task;
        std::shared_ptr<const CheckedRemoteTaskSnapshot> prepared_checked;
        std::shared_ptr<void> prepared_credit, send_credit;
        uint64_t dispatch_bytes = 0;
        std::shared_ptr<const RemoteTask> request_snapshot;
        std::future<int> submitting;
        std::future<RemoteStatus> reading;
        std::future<std::shared_ptr<PreparedTaskResult>> validating;
        std::future<std::vector<std::string>> reading_result;
        std::future<TaskResultMetadata> reading_task_result;
        std::optional<CancellationSource> result_cancellation;
        bool result_waiting = false, result_legacy = false;
        bool result_read_counted = false;
        // The control thread owns publication. Pool callbacks retain only
        // const views and may finish after cancellation drops this handle.
        std::shared_ptr<CandidateOutput> candidate;
        std::shared_ptr<PreparedTaskResult> prepared_result;
        // Keep the selected-output preparation while a stale metrics action
        // waits for its deadline and a free confirmation slot.
        std::optional<std::chrono::steady_clock::time_point> metrics_retry_at;
        bool needs_confirmation() const { return !prepared_result || metrics_retry_at.has_value(); }
        std::future<RemoteStatus> retiring;
        bool work_queued = false, counted_active = false, counted_selected = false;
        size_t counted_node = 0;
        std::optional<std::chrono::steady_clock::time_point> wake_at;
        std::optional<ResultWaitQueue::iterator> read_waiter, confirm_waiter;
    };
    TaskSetManager(StageExecutionIdentity execution, std::vector<RemoteTask> requests);
    explicit TaskSetManager(master_detail::TaskSetSubmission &&submission);
    bool finished() const;
    bool in_flight() const;
    bool has_results() const { return selected_count_ != 0; }
private:
    friend class TaskSchedulerQuery;
    friend class TaskSchedulerImpl;
    friend struct test::BatchFinalizationProbe;
    friend struct test::ResultProgressProbe;
    using Clock = std::chrono::steady_clock;
    // Background work only posts immutable identities. This mailbox may outlive
    // its manager while callbacks drain; it never owns Task/Attempt state.
    struct WorkInbox {
        std::mutex mutex;
        std::deque<std::pair<size_t, uint32_t>> events;
        void post(size_t index, uint32_t attempt);
        std::vector<std::pair<size_t, uint32_t>> take(size_t limit);
        bool pending();
    };
    void enable_events(const NetworkOptions &options);
    void produce(TaskSchedulerQuery &scheduler, size_t &budget);
    void consume_produced(size_t index);
    void discard_unreserved();
    void queue_task(size_t index);
    void arm(size_t index, Clock::time_point when);
    void refresh_task(size_t index);
    // Local running state/index removal only. Confirmed completion releases
    // Registry resources separately; unknown termination keeps its reservation.
    void remove_running_attempt(size_t index, TaskSchedulerQuery &scheduler,
        std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers);
    static void discard_candidate(Task &task);
    std::vector<ResultManifest> take_results();
    void release_result_read(Task &task, TaskSchedulerQuery &scheduler);
    void release_submission(Task &task);
    void reschedule(size_t index, TaskSchedulerQuery &scheduler);
    std::function<void()> completion(size_t index, TaskSchedulerQuery &scheduler);
    std::vector<size_t> take_work(TaskSchedulerQuery &scheduler, SchedulingOfferBatch &offers, size_t &budget);
    void finish_work(const std::vector<size_t> &work, TaskSchedulerQuery &scheduler);
    bool has_work();
    void advance(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers, size_t &budget);
    void observe_fetch_failure(size_t task, const RemoteStatus &status, TaskSchedulerQuery &scheduler);
    void retire(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers, size_t &budget);
    void fail(TaskFailureKind kind, const std::string &detail, size_t task, std::optional<uint32_t> input = {}, bool terminal = false, std::optional<TaskFailure> failure = {});
    // Deferred factories own immutable plan/output references, never Coordinator
    // aliases. Only one unadmitted expanded request is retained per TaskSet.
    std::function<RemoteTask(const TaskIdentity &)> materialize_;
    std::optional<size_t> materialized_;
    std::vector<RemoteTask> requests_;
    std::vector<Task> tasks_;
    std::set<size_t> pending_, active_, local_waiters_;
    std::set<size_t> unprepared_, producing_;
    struct PlacementWait {
        size_t task;
        std::weak_ptr<const RemoteTask> prepared;
        PlacementObservation observation;
        Clock::time_point at;
    };
    // At most one diagnostic sample per TaskSet; never consulted by scheduling.
    std::optional<PlacementWait> placement_wait_;
    struct SendAdmission {
        std::mutex mutex;
        bool open = true;
        void close() { std::lock_guard<std::mutex> lock(mutex); open=false; }
        // The sender may resume on an RPC thread. Remember only an empty
        // query permit, never a closed TaskSet gate or a Worker rejection.
        std::map<std::pair<size_t, uint32_t>, uint64_t> denied;
        std::optional<uint64_t> take_denial(size_t index, uint32_t attempt) {
            std::lock_guard<std::mutex> lock(mutex);
            auto entry = denied.extract({index, attempt});
            if (entry.empty()) return {};
            return entry.mapped();
        }
        std::shared_ptr<void> acquire(std::shared_ptr<void> query_credit, size_t index,
                                      uint32_t attempt, uint64_t epoch) {
            std::lock_guard<std::mutex> lock(mutex);
            if (!open) return {};
            if (!query_credit) {
                denied[{index, attempt}] = epoch;
                return {};
            }
            return std::make_shared<std::shared_ptr<void>>(std::move(query_credit));
        }
    };
    std::shared_ptr<SendAdmission> send_admission_ = std::make_shared<SendAdmission>();
    std::map<size_t, uint32_t> active_by_node_;
    size_t selected_count_ = 0;
    bool retirement_started_ = false;
    std::deque<size_t> runnable_;
    std::map<std::pair<Clock::time_point, size_t>, uint32_t> deadlines_;
    std::shared_ptr<WorkInbox> inbox_ = std::make_shared<WorkInbox>();
    StageExecutionIdentity execution_;
    bool zombie_ = false, event_emitted_ = false;
    uint64_t failed_attempts_ = 0, retried_attempts_ = 0;
    std::optional<TaskSetEvent> failure_;
    std::vector<TaskSetEvent> fetch_failure_notices_;
    std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
};
} // namespace lemo
