#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/scheduling.hpp"
#include <iomanip>
#include <algorithm>
#include <sstream>
#include <stdexcept>

namespace cspark {
uint64_t FifoTaskQueue::admit(const std::string &query) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto ticket = next_query_++;
    Query entry; entry.name = query;
    queries_.emplace(ticket, std::move(entry));
    return ticket;
}
void FifoTaskQueue::close(uint64_t ticket) {
    std::lock_guard<std::mutex> lock(mutex_);
    queries_.erase(ticket);
}
SchedulingHooks FifoTaskQueue::scheduling(uint64_t ticket, SchedulingHooks resources) {
    if (!resources.reserve || !resources.can_reserve || !resources.release || resources.place || resources.place_offers)
        throw std::invalid_argument("FIFO requires an unwrapped authoritative resource ledger");
    auto hooks = resources;
    hooks.ready_batch = [this, ticket](const std::vector<TaskIdentity> &tasks, const std::vector<SchedulingCandidate> &candidates) {
        if (tasks.empty()) return;
        auto view = std::make_shared<CandidateView>();
        view->candidates = candidates;
        for (const auto &candidate : candidates)
            if (!candidate.available) view->unavailable.push_back(candidate.worker);
        std::lock_guard<std::mutex> lock(mutex_);
        const auto query = queries_.find(ticket);
        if (query == queries_.end()) return;
        auto &ready = query->second.ready;
        for (const auto &task : tasks) {
            const auto key = std::make_pair(task.stage_id, task.task_id);
            const auto found = ready.find(key);
            const auto order = found == ready.end() ? next_task_++ : found->second.order;
            const auto since = found == ready.end() ? std::chrono::steady_clock::now() : found->second.ready_since;
            ready[key] = Entry{task, view, order, since};
            query->second.ready_order.emplace(order, key);
        }
        query->second.waiting = "waiting_capacity";
    };
    hooks.ready = [batch = hooks.ready_batch](const TaskIdentity &task, const std::vector<SchedulingCandidate> &candidates) {
        batch({task}, candidates);
    };
    hooks.withdraw = [this, ticket](const TaskIdentity &task) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto query = queries_.find(ticket);
        if (query == queries_.end()) return;
        const auto ready = query->second.ready.find({task.stage_id, task.task_id});
        if (ready != query->second.ready.end() && ready->second.identity == task) {
            query->second.ready_order.erase(ready->second.order);
            query->second.ready.erase(ready);
        }
        if (query->second.ready.empty()) query->second.waiting = "no_ready_tasks";
    };
    hooks.place_offers = [this, ticket, resources](SchedulingOfferBatch &offers,
        size_t start, const TaskIdentity &task) -> std::optional<size_t> {
        const auto &candidates = offers.candidates();
        std::lock_guard<std::mutex> lock(mutex_);
        const auto query = queries_.find(ticket);
        if (query == queries_.end()) return std::nullopt; // cancelled or terminal
        const auto current = query->second.ready.find({task.stage_id, task.task_id});
        if (current == query->second.ready.end() || !(current->second.identity == task)) return std::nullopt;
        // FIFO cannot place onto a locally occupied/unschedulable candidate.
        // Avoid constructing every predecessor proof when the final placement
        // loop would reject all candidates before consulting the ledger.
        if (offers.empty()) {
            query->second.waiting = "waiting_capacity";
            return std::nullopt;
        }
        // The queue lock pins entries/views through the synchronous ledger call.
        // The ledger checks live capacity first, then visits only the prefix
        // needed to prove precedence while retaining its reservation lock.
        const SchedulingPredecessorView predecessors = [&](const SchedulingPredecessorCheck &check) {
            for (auto prior = queries_.begin(); prior != queries_.end() && prior->first <= ticket; ++prior) {
                for (const auto &item : prior->second.ready_order) {
                    if (prior->first == ticket && item.first >= current->second.order) break;
                    const auto &entry = prior->second.ready.at(item.second);
                    if (!check(entry.identity, entry.candidates->unavailable)) return false;
                }
            }
            return true;
        };
        auto authoritative = resources;
        std::vector<SchedulingPredecessor> materialized;
        if (resources.reserve_prioritized_view) {
            authoritative.reserve = [&](const auto &worker, const auto &identity) {
                return resources.reserve_prioritized_view(worker, identity, predecessors);
            };
        } else if (resources.reserve_prioritized) {
            // Compatibility for external/isolated ledgers with the old hook.
            predecessors([&](const auto &identity, const auto &unavailable) {
                materialized.push_back({identity, unavailable}); return true;
            });
            authoritative.reserve = [&](const auto &worker, const auto &identity) {
                return resources.reserve_prioritized(worker, identity, materialized);
            };
        } else {
            const auto workers = resources.discover ? resources.discover() : std::vector<SchedulingWorker>{};
            for (auto prior = queries_.begin(); prior != queries_.end() && prior->first <= ticket; ++prior) {
                for (const auto &item : prior->second.ready_order) {
                    if (prior->first == ticket && item.first >= current->second.order) break;
                    const auto &entry = prior->second.ready.at(item.second);
                    for (const auto &worker : workers) {
                        const auto &view = entry.candidates->candidates;
                        const auto known = std::find_if(view.begin(), view.end(), [&](const auto &candidate) {
                            return candidate.worker.endpoint.str() == worker.endpoint.str() &&
                                candidate.worker.incarnation == worker.incarnation && candidate.worker.registration == worker.registration;
                        });
                        if ((known == view.end() || known->available) && resources.can_reserve(worker, entry.identity)) {
                            query->second.waiting = "fifo_predecessor";
                            return std::nullopt;
                        }
                    }
                }
            }
        }
        const auto placement = offers.reserve(start, task, authoritative.reserve);
        if (placement) {
            const auto wait_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - current->second.ready_since).count();
            query->second.ready_order.erase(current->second.order);
            query->second.ready.erase(current);
            ++query->second.dispatched;
            if (event_) {
                std::ostringstream event;
                event << "dispatch " << next_dispatch_++ << ' ' << ticket << ' ' << std::quoted(query->second.name)
                    << ' ' << std::quoted(remote_task_key(task)) << ' ' << candidates[*placement].worker.endpoint.str() << " wait_ns=" << wait_ns;
                try { event_(event.str()); } catch (...) { diagnostic_failed_ = true; }
            }
            query->second.waiting = query->second.ready.empty() ? "no_ready_tasks" : "waiting_capacity";
        } else query->second.waiting = "waiting_capacity";
        return placement;
    };
    hooks.place = [place = hooks.place_offers](const std::vector<SchedulingCandidate> &candidates,
        size_t start, const TaskIdentity &task) {
        SchedulingOfferBatch offers(candidates);
        return place(offers, start, task);
    };
    return hooks;
}
std::string FifoTaskQueue::describe() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::ostringstream out;
    out << "CSPARK_SCHEDULING 1 FIFO " << queries_.size();
    if (diagnostic_failed_) out << " diagnostic_failed=1";
    for (const auto &item : queries_) {
        const auto &query = item.second;
        out << '\n' << item.first << ' ' << std::quoted(query.name) << ' ' << query.ready.size()
            << ' ' << query.dispatched << ' ' << query.waiting;
        for (const auto &task : query.ready) out << "\n  task " << std::quoted(task_name(task.second.identity));
    }
    return out.str();
}
} // namespace cspark
