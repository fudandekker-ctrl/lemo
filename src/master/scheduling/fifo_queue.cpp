#include "cspark/common/log_record.hpp"
#include "cspark/protocol/log_context.hpp"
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
    if (!resources.reserve || !resources.release || resources.place_offers)
        throw std::invalid_argument("FIFO requires an unwrapped authoritative resource ledger");
    auto hooks = resources;
    hooks.priority = ticket;hooks.master_session=master_session_;
    { std::lock_guard<std::mutex> lock(mutex_);
      const auto query=queries_.find(ticket);if(query!=queries_.end())hooks.request_id=query->second.name; }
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
    hooks.dispatched = [this, ticket](const TaskIdentity &task, const SchedulingWorker &worker, uint64_t wait_ns, uint64_t stage_round) {
        uint64_t sequence;std::string request_id;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto query=queries_.find(ticket);if(query==queries_.end())return;
            ++query->second.dispatched;sequence=next_dispatch_++;request_id=query->second.name;
        }
        if(event_)capture_log([&] {
            LogRecord event("master","scheduler","INFO","dispatch");
            auto context=task_log_context(task,{request_id,stage_round,master_session_});
            context.worker=worker.endpoint.str();context.incarnation=worker.incarnation;
            context.registration=worker.registration;context.worker_id=worker.worker_id;
            event.context(context).field("sequence",sequence).field("ticket",ticket)
                .field("wait_ns",wait_ns).field("message","");
            log_task_field(event,task,true);
            if(!event_(std::move(event)))diagnostic_failed_=true;
        });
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
