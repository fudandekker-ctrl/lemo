#include "cspark/master/scheduling.hpp"
#include <set>
#include <stdexcept>

namespace cspark {
std::optional<size_t> reserve_worker(const std::vector<SchedulingCandidate> &candidates,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks) {
    if (hooks.place) return hooks.place(candidates, start, attempt);
    if (candidates.empty()) return std::nullopt;
    start %= candidates.size();
    for (size_t offset = 0; offset < candidates.size(); ++offset) {
        const auto index = (start + offset) % candidates.size();
        const auto &candidate = candidates[index];
        if (candidate.available && candidate.occupied < candidate.worker.slots &&
            (!hooks.reserve || hooks.reserve(candidate.worker, attempt))) return index;
    }
    return std::nullopt;
}

void validate_task_set(const std::vector<TaskIdentity> &tasks) {
    // Empty stages are handled by existing plan validation and need no dispatch.
    if (tasks.empty()) return;
    const auto &first = tasks.front();
    std::set<uint32_t> ids;
    for (const auto &task : tasks) {
        if (task.query_id.empty() || task.query_id != first.query_id ||
            task.stage_id != first.stage_id || !ids.insert(task.task_id).second)
            throw std::invalid_argument("task set mixes queries/stages or repeats a task");
    }
}
} // namespace cspark
