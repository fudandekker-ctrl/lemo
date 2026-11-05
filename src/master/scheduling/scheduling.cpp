#include "cspark/master/scheduling.hpp"
#include <set>
#include <algorithm>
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
    std::vector<size_t> ranked;
    do {
        const auto index = *current;
        if (!eligibility_ || eligibility_(candidates_[index].worker)) ranked.push_back(index);
        if (++current == available_.end()) current = available_.begin();
    } while (current != first);
    const auto less_load = [&](size_t a,size_t b) {
        return uint64_t(candidates_[a].occupied)*candidates_[b].worker.slots <
               uint64_t(candidates_[b].occupied)*candidates_[a].worker.slots;
    };
    if (!std::is_sorted(ranked.begin(),ranked.end(),less_load))
        std::stable_sort(ranked.begin(),ranked.end(),less_load);
    for (const auto index:ranked) {
        if(readiness_.wait_for_balance && less_load(ranked.front(),index)) break;
        if(readiness_.ready && !readiness_.ready(candidates_[index].worker)) continue;
        if(!reserve || reserve(candidates_[index].worker,attempt)) return index;
    }
    return std::nullopt;
}
std::optional<size_t> reserve_worker(SchedulingOfferBatch &offers,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks, WorkerEligibility eligibility, SchedulingReadiness readiness) {
    struct RestoreEligibility {
        SchedulingOfferBatch &offers;
        WorkerEligibility previous;
        SchedulingReadiness previous_readiness;
        ~RestoreEligibility() {
            offers.exchange_eligibility(std::move(previous));
            offers.exchange_readiness(std::move(previous_readiness));
        }
    } restore{offers, offers.exchange_eligibility(eligibility),offers.exchange_readiness(readiness)};
    const auto validate = [&](std::optional<size_t> selected) {
        if (selected && (*selected >= offers.candidates().size() ||
            (eligibility && !eligibility(offers.candidates()[*selected].worker)) ||
            (readiness.ready && !readiness.ready(offers.candidates()[*selected].worker))))
            throw std::invalid_argument("placement selected an incompatible Worker");
        return selected;
    };
    if (hooks.place_offers) return validate(hooks.place_offers(offers, start, attempt));
    return offers.reserve(start, attempt, hooks.reserve);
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
