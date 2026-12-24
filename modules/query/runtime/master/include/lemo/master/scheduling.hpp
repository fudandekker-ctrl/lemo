#pragma once

#include "lemo/cluster/resources.hpp"
#include "lemo/compilation/adaptive_options.hpp"
#include <cstdint>
#include <limits>
#include <optional>
#include <set>
#include <vector>

namespace lemo {
struct NetworkOptions {
    uint32_t max_attempts = 3; // Task-local attempt/failure budget only.
    int rpc_timeout_ms = 500;
    int task_timeout_ms = 60000;
    int admission_timeout_ms = 60000;
    bool aqe_enabled = true;
    AdaptiveOptimizationOptions aqe_rules;
    uint32_t result_retention_concurrency = 4; // 1 preserves serial admission; maximum 4.
    bool task_result_metadata = true;
    bool task_definition_reuse = true;
    bool broadcast_metadata_reuse = true;
    Endpoint shuffle_metadata_endpoint;
    uint32_t automatic_rewrite_percent = 10;
    // Preserve the existing consecutive-failure default independently of Task
    // retries. Like Spark, the effective total is max(total, consecutive).
    uint32_t max_consecutive_stage_attempts = 3;
    uint32_t max_stage_attempts = std::numeric_limits<int32_t>::max();
};

// Stage execution identity is allocated in memory by DAGScheduler and
// carried unchanged through TaskSet events. Task Attempt IDs remain monotonic.
struct StageExecutionIdentity {
    uint32_t stage_id = 0;
    uint64_t round = 0;
};
enum class TaskFailureKind { None, TaskError, ExecutorLost, FetchFailed, Cancelled, InvalidResult };
// Master treats Execution failures as permanent TaskError; infrastructure loss
// is retryable. Engine codes/messages are diagnostics, never retry policy.
struct TaskFailureReason {
    TaskFailureKind kind = TaskFailureKind::None;
    bool counts_towards_task_failures() const { return kind == TaskFailureKind::TaskError; }
    bool retry_task() const { return kind == TaskFailureKind::ExecutorLost; }
};
// FetchFailureNotice is an input-loss fact from a retiring FetchFailed TaskSet,
// not another terminal outcome or another failed Stage attempt.
enum class TaskSetEventKind { Completed, FetchFailed, Failed, FetchFailureNotice };
struct TaskSetEvent {
    uint64_t task_set = 0;
    StageExecutionIdentity execution;
    TaskSetEventKind kind = TaskSetEventKind::Completed;
    std::vector<ResultManifest> results;
    TaskFailureReason reason;
    std::string detail;
    std::optional<RemoteTask> failed_task;
    std::optional<uint32_t> failed_input;
    std::optional<TaskFailure> failure;
    uint64_t failed_attempts = 0, retried_attempts = 0;
};

struct RemoteAttempt {
    TaskIdentity identity;
    Endpoint worker;
    std::string state;
    std::string detail;
    uint64_t stage_round = 0;
    std::string incarnation = {}, registration = {}, worker_id = {};
    std::optional<TaskFailure> failure;
};

// One Query control turn owns a shared offer array and a reusable load-ordered
// index of locally available slots. This is advisory, never a capacity ledger.
using WorkerEligibility = std::function<bool(const SchedulingWorker &)>;
struct SchedulingReadiness {
    WorkerEligibility ready; // Transient sender availability, separate from execution capacity.
    bool wait_for_balance = false;
    WorkerEligibility preferred; // Optional process-local offer preference.
};
// Evidence from an actual placement attempt, never an admission decision.
// Rejections count only visited candidates; several gates may reject together.
struct PlacementObservation {
    bool observed = false, balance_wait = false;
    size_t workers = 0, available = 0, free = 0;
    size_t capability = 0, sender = 0, reservation = 0;
};
class SchedulingOfferBatch {
public:
    explicit SchedulingOfferBatch(std::vector<SchedulingCandidate> candidates);
    const std::vector<SchedulingCandidate> &candidates() const { return candidates_; }
    bool empty() const { return available_.empty(); }
    size_t available_workers() const { return available_workers_; }
    size_t free_workers() const { return available_.size(); }
    PlacementObservation *exchange_observation(PlacementObservation *observation) {
        std::swap(observation_, observation); return observation;
    }
    void update(size_t index, bool available, uint32_t occupied);
    WorkerEligibility exchange_eligibility(WorkerEligibility eligibility) {
        eligibility_.swap(eligibility); return eligibility;
    }
    SchedulingReadiness exchange_readiness(SchedulingReadiness readiness) {
        std::swap(readiness_,readiness); return readiness;
    }
    std::optional<size_t> reserve(size_t start, const TaskIdentity &attempt,
        const std::function<bool(const SchedulingWorker &, const TaskIdentity &)> &reserve);
private:
    struct OfferKey {
        uint32_t occupied, slots;
        size_t index;
    };
    struct OfferLess {
        bool operator()(const OfferKey &a, const OfferKey &b) const {
            const auto left = uint64_t(a.occupied) * b.slots;
            const auto right = uint64_t(b.occupied) * a.slots;
            return left != right ? left < right : a.index < b.index;
        }
    };
    std::vector<SchedulingCandidate> candidates_;
    std::set<OfferKey, OfferLess> available_;
    WorkerEligibility eligibility_;
    SchedulingReadiness readiness_;
    size_t available_workers_ = 0;
    PlacementObservation *observation_ = nullptr;
};
// Prefer the lowest occupied/slot ratio; rotate equal-load candidates. A returned index owns a
// successful resource reservation when hooks.reserve is present. No candidate
// means wait for capacity; this function neither retries nor changes a Task.
std::optional<size_t> reserve_worker(SchedulingOfferBatch &offers,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks,
    WorkerEligibility eligibility = {}, SchedulingReadiness readiness = {}, PlacementObservation *observation = nullptr);

// Check the scheduling boundary independently of SQL/input validation. Recovery
// may submit only a subset of a Stage, but cannot mix queries/stages or repeat a
// physical task in one submission. Attempt IDs are allocated by the scheduler.
void validate_task_set(const std::vector<TaskIdentity> &tasks);

namespace master_detail {
enum class TaskSetCheck { Valid, Foreign, Duplicate };

// Keep the checked requests together until the scheduler has also ruled out
// a conflicting live TaskSet. Only the manager consumes the submitted work.
class TaskSetSubmission {
public:
    TaskSetSubmission(StageExecutionIdentity execution, std::vector<RemoteTask> requests,
        const std::string *query = nullptr);
    bool matches_owner() const { return check_ != TaskSetCheck::Foreign; }
    StageExecutionIdentity execution() const { return execution_; }
    std::vector<RemoteTask> take_requests() &&;
private:
    StageExecutionIdentity execution_;
    std::vector<RemoteTask> requests_;
    TaskSetCheck check_ = TaskSetCheck::Valid;
};
}

} // namespace lemo
