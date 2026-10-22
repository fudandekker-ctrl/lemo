#pragma once

#include "cspark/master/resources.hpp"
#include <optional>
#include <vector>

namespace cspark {
struct NetworkOptions {
    uint32_t max_attempts = 3;
    int rpc_timeout_ms = 500;
    int task_timeout_ms = 60000;
    int admission_timeout_ms = 60000;
    std::string advertise_host = "127.0.0.1";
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

// Check the scheduling boundary independently of SQL/input validation. Recovery
// may submit only a subset of a Stage, but cannot mix queries/stages or repeat a
// physical task in one submission. Attempt IDs are allocated by the scheduler.
void validate_task_set(const std::vector<TaskIdentity> &tasks);

} // namespace cspark
