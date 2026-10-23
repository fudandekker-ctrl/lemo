#pragma once
#include "cspark/master/scheduling.hpp"
#include <chrono>

namespace cspark {
class TaskSchedulerImpl;
// Spark TaskSet / TaskSetManager subset. One immutable stage execution owns
// partition Attempt state; the scheduler owns placement and shared resources.
// State is serialized by TaskSchedulerImpl, never by Worker RPC threads.
class TaskSetManager {
public:
    using RepairInput = std::function<RemoteTask(const RemoteTask &, uint32_t)>;
    struct Task {
        uint32_t tries = 0;
        size_t node = 0, history_index = 0;
        bool active = false, submitted = false;
        std::chrono::steady_clock::time_point next_submit, deadline;
        std::chrono::steady_clock::time_point waiting_since = std::chrono::steady_clock::now();
        std::optional<ResultManifest> selected;
        std::optional<uint32_t> repair_input;
    };
    TaskSetManager(std::vector<RemoteTask> requests, RepairInput repair, uint64_t round);
    bool finished() const;
    bool repairing() const;
    bool in_flight() const;
    std::vector<ResultManifest> results() const;
private:
    friend class TaskSchedulerImpl;
    void advance(TaskSchedulerImpl &scheduler, std::vector<uint32_t> &occupied, bool &repairing);
    std::vector<RemoteTask> requests_;
    std::vector<Task> tasks_;
    RepairInput repair_;
    uint64_t stage_round_;
    bool suspended_ = false;
    std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
};
} // namespace cspark
