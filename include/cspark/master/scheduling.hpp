#pragma once

#include "cspark/master/resources.hpp"
#include "cspark/master/adaptive_options.hpp"
#include "cspark/plan/native_adaptive.hpp"
#include <optional>
#include <set>
#include <vector>

namespace cspark {
struct NetworkOptions {
    uint32_t max_attempts = 3;
    int rpc_timeout_ms = 500;
    int task_timeout_ms = 60000;
    int admission_timeout_ms = 60000;
    std::string advertise_host = "127.0.0.1";
    bool aqe_enabled = true;
    AdaptiveOptimizationOptions aqe_rules;
    NativeAdaptiveInspector native_adaptive_inspector = {};
};



// Reported task errors (SQL, input, protocol, etc.) are terminal. Signals and
// unexpected process exits are handled separately by the coordinator.
inline constexpr int worker_task_error_exit_code = 20;

enum class TaskState { Pending, Running, Succeeded, Failed };
enum class FailureKind { None, TaskError, WorkerLost, LaunchError, InvalidResult, StageAborted };

struct AttemptReport {
    TaskSpec spec;
    TaskState state = TaskState::Pending;
    FailureKind failure = FailureKind::None;
    std::string detail;
};

struct TaskReport {
    TaskSpec initial_spec;
    TaskState state = TaskState::Pending;
    std::vector<AttemptReport> attempts;
    std::optional<ResultManifest> selected;
};

// Stage execution identity is allocated in memory by StageExecutionState and
// carried unchanged through TaskSet events. Task Attempt IDs remain monotonic.
struct StageExecutionIdentity {
    uint32_t stage_id = 0;
    uint64_t round = 0;
};
enum class TaskFailureKind { None, TaskError, ExecutorLost, FetchFailed, Cancelled, InvalidResult };
// The current Worker protocol reports generic SQL/input errors as permanent.
// Do not infer retryability from error text; infrastructure loss is retryable.
struct TaskFailureReason {
    TaskFailureKind kind = TaskFailureKind::None;
    bool counts_towards_task_failures() const { return kind == TaskFailureKind::TaskError; }
    bool retry_task() const { return kind == TaskFailureKind::ExecutorLost; }
};
enum class TaskSetEventKind { Completed, FetchFailed, Failed };
struct TaskSetEvent {
    uint64_t task_set = 0;
    StageExecutionIdentity execution;
    TaskSetEventKind kind = TaskSetEventKind::Completed;
    std::vector<ResultManifest> results;
    TaskFailureReason reason;
    std::string detail;
    std::optional<RemoteTask> failed_task;
    std::optional<uint32_t> failed_input;
};

struct RemoteAttempt {
    TaskIdentity identity;
    Endpoint worker;
    std::string state;
    std::string detail;
    uint64_t stage_round = 0;
};

// Preserve the existing rotating placement policy. A returned index owns a
// successful resource reservation when hooks.reserve is present. No candidate
// means wait for capacity; this function neither retries nor changes a Task.
std::optional<size_t> reserve_worker(const std::vector<SchedulingCandidate> &candidates,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks);

// One Query control turn owns a shared offer array and an index of locally
// available slots. This is an advisory view, never a second capacity ledger.
using WorkerEligibility = std::function<bool(const SchedulingWorker &)>;
class SchedulingOfferBatch {
public:
    explicit SchedulingOfferBatch(std::vector<SchedulingCandidate> candidates);
    const std::vector<SchedulingCandidate> &candidates() const { return candidates_; }
    bool empty() const { return available_.empty(); }
    void update(size_t index, bool available, uint32_t occupied);
    WorkerEligibility exchange_eligibility(WorkerEligibility eligibility) {
        eligibility_.swap(eligibility); return eligibility;
    }
    std::optional<size_t> reserve(size_t start, const TaskIdentity &attempt,
        const std::function<bool(const SchedulingWorker &, const TaskIdentity &)> &reserve);
private:
    std::vector<SchedulingCandidate> candidates_;
    std::set<size_t> available_;
    WorkerEligibility eligibility_;
};
std::optional<size_t> reserve_worker(SchedulingOfferBatch &offers,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks,
    WorkerEligibility eligibility = {});

// Check the scheduling boundary independently of SQL/input validation. Recovery
// may submit only a subset of a Stage, but cannot mix queries/stages or repeat a
// physical task in one submission. Attempt IDs are allocated by the scheduler.
void validate_task_set(const std::vector<TaskIdentity> &tasks);

} // namespace cspark
