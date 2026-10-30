#include "cspark/master/scheduling.hpp"
#include <set>
#include <stdexcept>

namespace cspark {
SchedulingOfferBatch::SchedulingOfferBatch(std::vector<SchedulingCandidate> candidates)
    : candidates_(std::move(candidates)) {
    for (size_t i = 0; i < candidates_.size(); ++i)
        if (candidates_[i].available && candidates_[i].occupied < candidates_[i].worker.slots)
            available_.insert(available_.end(), i);
}
void SchedulingOfferBatch::update(size_t index, bool available, uint32_t occupied) {
    auto &candidate = candidates_.at(index);
    candidate.available = available;
    candidate.occupied = occupied;
    if (available && occupied < candidate.worker.slots) available_.insert(index);
    else available_.erase(index);
}
std::optional<size_t> SchedulingOfferBatch::reserve(size_t start, const TaskIdentity &attempt,
    const std::function<bool(const SchedulingWorker &, const TaskIdentity &)> &reserve) {
    if (empty()) return std::nullopt;
    auto current = available_.lower_bound(start % candidates_.size());
    if (current == available_.end()) current = available_.begin();
    const auto first = current;
    do {
        const auto index = *current;
        if ((!eligibility_ || eligibility_(candidates_[index].worker)) &&
            (!reserve || reserve(candidates_[index].worker, attempt))) return index;
        if (++current == available_.end()) current = available_.begin();
    } while (current != first);
    return std::nullopt;
}
std::optional<size_t> reserve_worker(SchedulingOfferBatch &offers,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks, WorkerEligibility eligibility) {
    struct RestoreEligibility {
        SchedulingOfferBatch &offers;
        WorkerEligibility previous;
        ~RestoreEligibility() { offers.exchange_eligibility(std::move(previous)); }
    } restore{offers, offers.exchange_eligibility(eligibility)};
    const auto validate = [&](std::optional<size_t> selected) {
        if (selected && (*selected >= offers.candidates().size() ||
            (eligibility && !eligibility(offers.candidates()[*selected].worker))))
            throw std::invalid_argument("placement selected an incompatible Worker");
        return selected;
    };
    if (hooks.place_offers) return validate(hooks.place_offers(offers, start, attempt));
    if (hooks.place) {
        auto candidates = offers.candidates();
        for (auto &candidate : candidates)
            candidate.available = candidate.available && (!eligibility || eligibility(candidate.worker));
        return validate(hooks.place(candidates, start, attempt));
    }
    return offers.reserve(start, attempt, hooks.reserve);
}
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
