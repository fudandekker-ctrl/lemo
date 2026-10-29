#pragma once
#include "cspark/master/resources.hpp"
#include <map>
#include <mutex>
#include <memory>
#include <chrono>

namespace cspark {
// Master-wide admission order. Only published ready tasks compete; no resource
// is pre-reserved on behalf of a sleeping query. All callbacks are synchronous.
class FifoTaskQueue {
public:
    explicit FifoTaskQueue(std::function<void(const std::string &)> event = {}) : event_(std::move(event)) {}
    uint64_t admit(const std::string &query);
    SchedulingHooks scheduling(uint64_t ticket, SchedulingHooks resources);
    void close(uint64_t ticket);
    std::string describe() const;
private:
    struct CandidateView {
        std::vector<SchedulingCandidate> candidates;
        std::vector<SchedulingWorker> unavailable;
    };
    struct Entry {
        TaskIdentity identity;
        std::shared_ptr<const CandidateView> candidates;
        uint64_t order = 0;
        std::chrono::steady_clock::time_point ready_since = std::chrono::steady_clock::now();
    };
    struct Query {
        std::string name;
        std::map<std::pair<uint32_t, uint32_t>, Entry> ready;
        std::map<uint64_t, std::pair<uint32_t, uint32_t>> ready_order;
        uint64_t dispatched = 0;
        std::string waiting = "no_ready_tasks";
    };
    std::function<void(const std::string &)> event_;
    bool diagnostic_failed_ = false;
    uint64_t next_dispatch_ = 0;
    mutable std::mutex mutex_;
    uint64_t next_query_ = 0, next_task_ = 0;
    std::map<uint64_t, Query> queries_;
};
} // namespace cspark
