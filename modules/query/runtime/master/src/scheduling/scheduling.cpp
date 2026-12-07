#include "lemo/master/scheduling.hpp"
#include <set>
#include <algorithm>
#include <stdexcept>

namespace lemo {
SchedulingOfferBatch::SchedulingOfferBatch(std::vector<SchedulingCandidate> candidates)
    : candidates_(std::move(candidates)) {
    for (size_t i = 0; i < candidates_.size(); ++i) {
        if (candidates_[i].available) ++available_workers_;
        if (candidates_[i].available && candidates_[i].occupied < candidates_[i].worker.slots)
            available_.insert({candidates_[i].occupied, candidates_[i].worker.slots, i});
    }
}
void SchedulingOfferBatch::update(size_t index, bool available, uint32_t occupied) {
    auto &candidate = candidates_.at(index);
    if (candidate.available != available) {
        if (available) ++available_workers_; else --available_workers_;
    }
    if (candidate.available && candidate.occupied < candidate.worker.slots)
        available_.erase({candidate.occupied, candidate.worker.slots, index});
    candidate.available = available;
    candidate.occupied = occupied;
    if (available && occupied < candidate.worker.slots)
        available_.insert({occupied, candidate.worker.slots, index});
}
std::optional<size_t> SchedulingOfferBatch::reserve(size_t start, const TaskIdentity &attempt,
    const std::function<bool(const SchedulingWorker &, const TaskIdentity &)> &reserve) {
    if (observation_) *observation_ = {true, false, candidates_.size(), available_workers_, available_.size(), 0, 0, 0};
    if (empty()) return std::nullopt;
    start %= candidates_.size();
    const auto place = [&](bool preferred_only) -> std::optional<size_t> {
        for (auto group = available_.begin(); group != available_.end();) {
            const auto occupied = group->occupied, slots = group->slots;
            const auto end = available_.lower_bound({occupied, slots, candidates_.size()});
            auto current = available_.lower_bound({occupied, slots, start});
            if (current == end) current = group;
            const auto first = current;
            bool compatible = false;
            do {
                const auto index = current->index;
                const auto &worker = candidates_[index].worker;
                const bool preferred = readiness_.preferred && readiness_.preferred(worker);
                const bool eligible = !eligibility_ || eligibility_(worker);
                if (preferred_only == preferred) {
                    compatible |= eligible;
                    if (eligible) {
                        if (!readiness_.ready || readiness_.ready(worker)) {
                            if (!reserve || reserve(worker, attempt)) return index;
                            if (observation_) ++observation_->reservation;
                        } else if (observation_) ++observation_->sender;
                    } else if (observation_) ++observation_->capability;
                } else if (!preferred_only) compatible |= eligible;
                if (++current == end) current = group;
            } while (current != first);
            if (!preferred_only && compatible && readiness_.wait_for_balance) {
                if (observation_) observation_->balance_wait = true;
                return std::nullopt;
            }
            group = end;
        }
        return std::nullopt;
    };
    // Like Spark, try a preferred process before falling back to general offers.
    // Keep normalized load and rotation within each pass.
    if (readiness_.preferred) {
        if (const auto local=place(true)) return local;
    }
    return place(false);
}
std::optional<size_t> reserve_worker(SchedulingOfferBatch &offers,
    size_t start, const TaskIdentity &attempt, const SchedulingHooks &hooks, WorkerEligibility eligibility,
    SchedulingReadiness readiness, PlacementObservation *observation) {
    if (observation) *observation = {};
    struct RestoreEligibility {
        SchedulingOfferBatch &offers;
        WorkerEligibility previous;
        SchedulingReadiness previous_readiness;
        PlacementObservation *previous_observation;
        ~RestoreEligibility() {
            offers.exchange_eligibility(std::move(previous));
            offers.exchange_readiness(std::move(previous_readiness));
            offers.exchange_observation(previous_observation);
        }
    } restore{offers, offers.exchange_eligibility(eligibility),offers.exchange_readiness(readiness),
        offers.exchange_observation(observation)};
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
} // namespace lemo
