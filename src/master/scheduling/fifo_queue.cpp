#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/scheduling.hpp"
#include <iomanip>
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
    if (!resources.reserve || !resources.release || resources.place)
        throw std::invalid_argument("FIFO requires an unwrapped authoritative resource ledger");
    auto hooks = resources;
    hooks.priority = ticket;
    hooks.place = [this, ticket, resources](const std::vector<SchedulingCandidate> &candidates,
        size_t start, const TaskIdentity &task) -> std::optional<size_t> {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto query = queries_.find(ticket);
        if (query == queries_.end()) return std::nullopt;
        // TaskSet order is owned by the central scheduler, not re-proved by
        // scanning predecessor Tasks inside the resource ledger.
        return reserve_worker(candidates, start, task, resources);
    };
    hooks.place_offers = [this, ticket, resources](SchedulingOfferBatch &offers,
        size_t start, const TaskIdentity &task) -> std::optional<size_t> {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!queries_.count(ticket)) return std::nullopt;
        return offers.reserve(start, task, resources.reserve);
    };
    hooks.task_set_pending = [this, ticket](uint32_t stage, uint64_t round, size_t count) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto query = queries_.find(ticket);
        if (query == queries_.end()) return;
        auto &pending = query->second.pending;
        const auto old = pending.find(stage);
        if (old != pending.end() && old->second.first > round) return;
        if (count) pending[stage] = {round, count};
        else if (old != pending.end()) pending.erase(old);
    };
    hooks.dispatched = [this, ticket](const TaskIdentity &task, const SchedulingWorker &worker, uint64_t wait_ns) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto query = queries_.find(ticket);
        if (query == queries_.end()) return;
        ++query->second.dispatched;
        if (event_) {
            std::ostringstream event;
            event << "dispatch " << next_dispatch_++ << ' ' << ticket << ' ' << std::quoted(query->second.name)
                << ' ' << std::quoted(remote_task_key(task)) << ' ' << worker.endpoint.str() << " wait_ns=" << wait_ns;
            try { event_(event.str()); } catch (...) { diagnostic_failed_ = true; }
        }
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
        size_t pending = 0;
        for (const auto &stage : query.pending) pending += stage.second.second;
        out << '\n' << item.first << ' ' << std::quoted(query.name) << ' ' << pending << ' '
            << query.dispatched << ' ' << (pending ? "waiting_capacity" : "no_ready_tasks");
    }
    return out.str();
}
} // namespace cspark
