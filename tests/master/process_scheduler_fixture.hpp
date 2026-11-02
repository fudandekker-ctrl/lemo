#pragma once

#include "cspark/protocol/task.hpp"
#include <filesystem>

#include <optional>
#include <vector>

namespace cspark::test {

// Reported task errors (SQL, input, protocol, etc.) are terminal. Signals and
// unexpected process exits are handled separately by this test harness.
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

// Test-only child-process harness for task failure injection; not a runtime scheduler.
class ProcessSchedulerFixture {
public:
    // max_attempts includes the first execution; no timeout or upstream recomputation.
    explicit ProcessSchedulerFixture(std::filesystem::path executable, uint32_t max_attempts = 3);
    std::vector<ResultManifest> run(const std::vector<TaskSpec> &specs);
    const std::vector<TaskReport> &reports() const { return reports_; }

private:
    std::filesystem::path executable_;
    uint32_t max_attempts_;
    std::vector<TaskReport> reports_;
};

} // namespace cspark::test
