#pragma once
#include "cspark/master/resources.hpp"
#include <map>
#include <mutex>
#include <chrono>

namespace cspark {
// Query admission priorities and dispatch diagnostics. TaskSchedulerImpl orders
// TaskSets; this boundary never stores per-Task Worker candidates.
class FifoTaskQueue {
public:
    explicit FifoTaskQueue(std::function<void(const std::string &)> event = {}) : event_(std::move(event)) {}
    uint64_t admit(const std::string &query);
    SchedulingHooks scheduling(uint64_t ticket, SchedulingHooks resources);
    void close(uint64_t ticket);
    std::string describe() const;
private:
    struct Query {
        std::string name;
        uint64_t dispatched = 0;
        std::map<uint32_t, std::pair<uint64_t, size_t>> pending;
    };
    std::function<void(const std::string &)> event_;
    bool diagnostic_failed_ = false;
    uint64_t next_dispatch_ = 0;
    mutable std::mutex mutex_;
    uint64_t next_query_ = 0;
    std::map<uint64_t, Query> queries_;
};
} // namespace cspark
