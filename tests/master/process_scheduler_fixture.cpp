#include "process_scheduler_fixture.hpp"

#include <cerrno>
#include <csignal>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <limits>
#include <set>
#include <spawn.h>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;

namespace cspark::test {
namespace fs = std::filesystem;
namespace {
struct Child {
    pid_t pid;
    size_t task;
};

// Exceptions cannot leave workers running or unreaped.
struct Reaper {
    std::vector<Child> &children;
    ~Reaper() {
        for (const auto &child : children) {
            if (child.pid > 0) kill(child.pid, SIGKILL);
        }
        for (const auto &child : children) {
            if (child.pid <= 0) continue;
            while (waitpid(child.pid, nullptr, 0) < 0 && errno == EINTR) {}
        }
    }
};

const char *state_name(TaskState state) {
    switch (state) {
    case TaskState::Pending: return "pending";
    case TaskState::Running: return "running";
    case TaskState::Succeeded: return "succeeded";
    case TaskState::Failed: return "failed";
    }
    return "unknown";
}

void transition(TaskReport &task, TaskState state) {
    task.state = state;
    const auto &id = task.attempts.empty() ? task.initial_spec.identity : task.attempts.back().spec.identity;
    std::cout << "scheduler query=" << std::quoted(id.query_id) << ' ' << task_name(id)
              << " state=" << state_name(state);
    if (!task.attempts.empty() && !task.attempts.back().detail.empty()) {
        std::cout << " detail=" << task.attempts.back().detail;
    }
    std::cout << std::endl;
}

void failed_attempt(TaskReport &task, FailureKind kind, const std::string &detail,
                    bool retryable, uint32_t max_attempts, std::string &stage_failure) {
    auto &attempt = task.attempts.back();
    attempt.state = TaskState::Failed;
    attempt.failure = kind;
    attempt.detail = detail;
    if (retryable && task.attempts.size() < max_attempts) {
        transition(task, TaskState::Pending);
    } else {
        transition(task, TaskState::Failed);
        if (stage_failure.empty()) {
            stage_failure = task_name(attempt.spec.identity) + ": " + detail +
                            (retryable ? " (attempt limit reached)" : " (not retryable)");
        }
    }
}

TaskSpec next_attempt(const TaskReport &task) {
    auto spec = task.initial_spec;
    spec.identity.attempt_id += static_cast<uint32_t>(task.attempts.size());
    if (!task.attempts.empty()) {
        spec.output_directory = spec.output_directory.parent_path() / task_name(spec.identity);
    }
    return spec;
}
} // namespace

ProcessSchedulerFixture::ProcessSchedulerFixture(fs::path executable, uint32_t max_attempts)
    : executable_(std::move(executable)), max_attempts_(max_attempts) {
    if (max_attempts == 0 || max_attempts > 1000) throw std::invalid_argument("max_attempts must be 1..1000");
}

std::vector<ResultManifest> ProcessSchedulerFixture::run(const std::vector<TaskSpec> &specs) {
    reports_.clear();
    if (specs.empty()) throw std::invalid_argument("cannot run empty stage");
    std::set<uint32_t> task_ids;
    std::set<fs::path> outputs;
    for (const auto &spec : specs) {
        validate_task_spec(spec);
        if (spec.identity.query_id != specs.front().identity.query_id ||
            spec.identity.stage_id != specs.front().identity.stage_id ||
            !task_ids.insert(spec.identity.task_id).second) {
            throw std::invalid_argument("stage requires unique logical tasks from one query and stage");
        }
        if (spec.identity.attempt_id > std::numeric_limits<uint32_t>::max() - (max_attempts_ - 1)) {
            throw std::invalid_argument("attempt id would overflow");
        }
        for (uint32_t offset = 0; offset < max_attempts_; ++offset) {
            auto id = spec.identity;
            id.attempt_id += offset;
            const auto output = offset == 0 ? spec.output_directory :
                                spec.output_directory.parent_path() / task_name(id);
            if (!outputs.insert(output).second) throw std::invalid_argument("task output directories overlap");
        }
        reports_.push_back({spec, TaskState::Pending, {}, {}});
    }
    for (auto &task : reports_) transition(task, TaskState::Pending);
    try {
        while (true) {
            std::string stage_failure;
            std::vector<Child> children;
            children.reserve(reports_.size());
            Reaper reaper{children};
            for (size_t i = 0; i < reports_.size(); ++i) {
                auto &task = reports_[i];
                if (task.state != TaskState::Pending) continue;
                task.attempts.push_back({next_attempt(task), TaskState::Pending, FailureKind::None, {}});
                auto &attempt = task.attempts.back();
                try {
                    const auto directory = attempt.spec.output_directory.parent_path() / "tasks";
                    fs::create_directories(directory);
                    const auto file = directory / (task_name(attempt.spec.identity) + ".task");
                    write_task_spec(file, attempt.spec);
                    std::vector<std::string> args = {executable_.string(), "worker", file.string()};
                    std::vector<char *> argv;
                    for (auto &arg : args) argv.push_back(arg.data());
                    argv.push_back(nullptr);
                    pid_t pid;
                    const int status = posix_spawn(&pid, executable_.c_str(), nullptr, nullptr, argv.data(), environ);
                    if (status) {
                        failed_attempt(task, FailureKind::LaunchError, std::strerror(status),
                                       status == EAGAIN || status == ENOMEM, max_attempts_, stage_failure);
                        if (!stage_failure.empty()) break;
                        continue;
                    }
                    children.push_back({pid, i});
                    attempt.state = TaskState::Running;
                    transition(task, TaskState::Running);
                } catch (const std::exception &error) {
                    failed_attempt(task, FailureKind::TaskError, error.what(), false, max_attempts_, stage_failure);
                    break;
                }
            }
            for (auto &child : children) {
                auto &task = reports_[child.task];
                auto &attempt = task.attempts.back();
                int status = 0;
                pid_t waited;
                do { waited = waitpid(child.pid, &status, 0); } while (waited < 0 && errno == EINTR);
                if (waited < 0) throw std::runtime_error("waitpid failed: " + std::string(std::strerror(errno)));
                child.pid = -1;
                if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
                    try {
                        task.selected = accept_result(attempt.spec);
                        attempt.state = TaskState::Succeeded;
                        transition(task, TaskState::Succeeded);
                    } catch (const std::exception &error) {
                        failed_attempt(task, FailureKind::InvalidResult, error.what(), false, max_attempts_, stage_failure);
                    }
                } else {
                    const bool terminal = WIFEXITED(status) && WEXITSTATUS(status) == worker_task_error_exit_code;
                    const std::string detail = WIFSIGNALED(status) ? "worker killed by signal " + std::to_string(WTERMSIG(status)) :
                                               "worker exit " + std::to_string(WEXITSTATUS(status));
                    failed_attempt(task, terminal ? FailureKind::TaskError : FailureKind::WorkerLost,
                                   detail, !terminal, max_attempts_, stage_failure);
                }
            }
            if (!stage_failure.empty()) throw std::runtime_error(stage_failure);
            bool pending = false;
            for (const auto &task : reports_) pending |= task.state == TaskState::Pending;
            if (!pending) break;
        }
    } catch (...) {
        for (auto &task : reports_) {
            if (task.state == TaskState::Succeeded || task.state == TaskState::Failed) continue;
            if (!task.attempts.empty() && task.attempts.back().state == TaskState::Running) {
                auto &attempt = task.attempts.back();
                attempt.state = TaskState::Failed;
                attempt.failure = FailureKind::StageAborted;
                attempt.detail = "stage aborted";
            }
            transition(task, TaskState::Failed);
        }
        throw;
    }
    std::vector<ResultManifest> selected;
    for (const auto &task : reports_) selected.push_back(*task.selected);
    return selected;
}
} // namespace cspark::test
