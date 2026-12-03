#pragma once
#include "lemo/cluster/resources.hpp"
#include <algorithm>
#include <memory>
#include <map>
#include <mutex>
#include <stdexcept>
#include <tuple>

namespace lemo {
// Local pipeline admission only. These credits never release Registry slots.
struct DispatchPipelineLimits {
    size_t preparation_threads = 8, sender_threads = 8;
    size_t prepared_tasks = 1024, query_prepared_tasks = 256;
    size_t sends = 1024, query_sends = 256, worker_sends = 4;
    uint64_t prepared_bytes = 256ULL << 20, query_prepared_bytes = 64ULL << 20;
    uint64_t send_bytes = 256ULL << 20, query_send_bytes = 64ULL << 20, worker_send_bytes = 64ULL << 20;
};
class DispatchBudget {
    struct Usage { size_t count = 0; uint64_t bytes = 0; };
    using Worker = std::tuple<std::string,std::string,std::string>;
    struct State {
        explicit State(DispatchPipelineLimits value) : limits(value) {}
        DispatchPipelineLimits limits;
        std::mutex mutex;
        Usage prepared, sends;
        std::map<std::string,Usage> prepared_queries, sending_queries;
        std::map<Worker,Usage> workers;
        std::function<void()> wake;
    };
    struct Credit {
        std::shared_ptr<State> state;
        std::string query;
        std::optional<Worker> worker;
        uint64_t bytes;
        bool installed = false;
        ~Credit() {
            if (!installed) return;
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                const auto release = [&](auto &map,const auto &key) {
                    auto i = map.find(key); --i->second.count; i->second.bytes -= bytes;
                    if (!i->second.count) map.erase(i);
                };
                auto &total = worker ? state->sends : state->prepared;
                --total.count; total.bytes -= bytes;
                if (worker) { release(state->workers,*worker); release(state->sending_queries,query); }
                else release(state->prepared_queries,query);
            }
            try { if (state->wake) state->wake(); } catch (...) {}
        }
    };
    static bool fits(const Usage &used,size_t count,uint64_t bytes,uint64_t charge) {
        return used.count < count && charge <= bytes && used.bytes <= bytes-charge;
    }
    static Worker key(const SchedulingWorker &worker) {
        return {worker.endpoint.str(),worker.incarnation,worker.registration};
    }
    template<class K> static Usage usage(const std::map<K,Usage> &map,const K &key) {
        const auto i=map.find(key); return i==map.end() ? Usage{} : i->second;
    }
    bool available_locked(const std::string &query,uint64_t charge,const std::optional<Worker> &worker) const {
        const auto &s=*state_; const auto &l=s.limits;
        if (!worker) return fits(s.prepared,l.prepared_tasks,l.prepared_bytes,charge) &&
            fits(usage(s.prepared_queries,query),l.query_prepared_tasks,l.query_prepared_bytes,charge);
        return fits(s.sends,l.sends,l.send_bytes,charge) &&
            fits(usage(s.sending_queries,query),l.query_sends,l.query_send_bytes,charge) &&
            fits(usage(s.workers,*worker),l.worker_sends,l.worker_send_bytes,charge);
    }
    std::shared_ptr<void> acquire(const std::string &query,uint64_t charge,std::optional<Worker> worker) {
        const auto &l=state_->limits;
        const auto limit=worker ? std::min({l.send_bytes,l.query_send_bytes,l.worker_send_bytes}) :
            std::min({l.prepared_bytes,l.query_prepared_bytes,l.send_bytes,l.query_send_bytes,l.worker_send_bytes});
        if (!charge || charge>limit) throw std::runtime_error("Task exceeds local dispatch byte budget");
        auto credit=std::make_shared<Credit>(); credit->state=state_; credit->query=query;
        credit->worker=worker; credit->bytes=charge;
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (!available_locked(query,charge,worker)) return {};
        auto &q = worker ? state_->sending_queries[query] : state_->prepared_queries[query];
        Usage *w = worker ? &state_->workers[*worker] : nullptr;
        auto &total=worker ? state_->sends : state_->prepared;
        ++total.count; total.bytes+=charge; ++q.count; q.bytes+=charge;
        if (w) { ++w->count; w->bytes+=charge; }
        credit->installed=true;
        return credit;
    }
public:
    struct Snapshot {
        DispatchPipelineLimits limits;
        size_t prepared_tasks, sends, query_prepared_tasks, query_sends;
        uint64_t prepared_bytes, send_bytes, query_prepared_bytes, query_send_bytes;
        struct Blockers { bool global_count, query_count, global_bytes, query_bytes; };
        // Exact sampled charge, including byte headroom below a nominal limit.
        // Pure observation: no credit acquisition or worker inspection.
        Blockers blockers(bool preparation, uint64_t bytes) const {
            const auto &l = limits;
            const auto lacks_bytes = [bytes](uint64_t used, uint64_t limit) {
                return bytes > limit || used > limit - bytes;
            };
            return preparation ? Blockers{prepared_tasks >= l.prepared_tasks, query_prepared_tasks >= l.query_prepared_tasks,
                lacks_bytes(prepared_bytes,l.prepared_bytes), lacks_bytes(query_prepared_bytes,l.query_prepared_bytes)} :
                Blockers{sends >= l.sends, query_sends >= l.query_sends,
                    lacks_bytes(send_bytes,l.send_bytes), lacks_bytes(query_send_bytes,l.query_send_bytes)};
        }
    };
    // On-demand observation only; never wait behind admission or credit release.
    std::optional<Snapshot> snapshot(const std::string &query = {}) const {
        std::unique_lock<std::mutex> lock(state_->mutex, std::try_to_lock);
        if (!lock.owns_lock()) return {};
        const auto prepared = usage(state_->prepared_queries, query);
        const auto sends = usage(state_->sending_queries, query);
        return Snapshot{state_->limits, state_->prepared.count, state_->sends.count,
            prepared.count, sends.count, state_->prepared.bytes, state_->sends.bytes,
            prepared.bytes, sends.bytes};
    }
    explicit DispatchBudget(DispatchPipelineLimits limits) : state_(std::make_shared<State>(limits)) {
        if (!limits.preparation_threads || !limits.sender_threads || !limits.prepared_tasks || !limits.query_prepared_tasks ||
            !limits.sends || !limits.query_sends || !limits.worker_sends || !limits.prepared_bytes ||
            !limits.query_prepared_bytes || !limits.send_bytes || !limits.query_send_bytes || !limits.worker_send_bytes)
            throw std::invalid_argument("empty dispatch pipeline budget");
    }
    void set_wake(std::function<void()> wake) { state_->wake=std::move(wake); }
    // Immutable per-entry limit, independent of transient queue occupancy.
    // Callers can discard optional preparation data before ordinary admission.
    bool fits_preparation(uint64_t bytes) const noexcept {
        const auto &l=state_->limits;
        return bytes && bytes<=std::min({l.prepared_bytes,l.query_prepared_bytes,l.send_bytes,l.query_send_bytes,l.worker_send_bytes});
    }
    std::shared_ptr<void> prepare(const std::string &query,uint64_t bytes) { return acquire(query,bytes,{}); }
    std::shared_ptr<void> send(const std::string &query,uint64_t bytes,const SchedulingWorker &worker) {
        return acquire(query,bytes,key(worker));
    }
    bool can_send(const std::string &query,uint64_t bytes,const SchedulingWorker &worker) const {
        std::lock_guard<std::mutex> lock(state_->mutex); return available_locked(query,bytes,key(worker));
    }
    bool can_send(const std::string &query) const {
        std::lock_guard<std::mutex> lock(state_->mutex); const auto &l=state_->limits;
        return fits(state_->sends,l.sends,l.send_bytes,1) &&
            fits(usage(state_->sending_queries,query),l.query_sends,l.query_send_bytes,1);
    }
private:
    std::shared_ptr<State> state_;
};
} // namespace lemo
