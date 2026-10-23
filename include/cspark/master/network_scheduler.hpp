#pragma once
#include "cspark/master/scheduling.hpp"
#include <map>

namespace cspark {
struct SchedulingNode {
    Endpoint endpoint;
    std::string incarnation;
    bool alive = true;
    uint32_t slots = 0;
    std::string registration = {};
    bool schedulable = true;
    SchedulingWorker descriptor() const { return {endpoint, incarnation, registration, slots}; }
};

// Prepared data has been validated but is not selected until the scheduler
// publishes the checkpoint under the current registration fence.
struct PreparedTaskResult {
    std::string publication_sha256;
    std::vector<std::string> output_sha256;
    std::function<void()> selected;
};
struct NetworkSchedulingCallbacks {
    std::function<void()> check_cancelled;
    // Must serialize the action with query cancellation acceptance.
    std::function<void(const std::function<void()> &)> submit_fenced;
    std::function<void(RemoteTask &)> prepare_attempt;
    std::function<PreparedTaskResult(const RemoteTask &, const SchedulingWorker &, const ResultManifest &)> prepare_result;
    std::function<void(const RemoteAttempt &)> event;
    std::function<void(const RemoteAttempt &, const SchedulingWorker &)> timing;
    std::function<void(const TaskIdentity &, const SchedulingWorker &)> profile;
};

// One scheduler per Query, driven synchronously by its coordinator. run may be
// reentered by input repair to recompute a producer. Attempt budgets and Worker
// health are shared across such invocations; running task sets remain on stack.
// Callbacks are synchronous and must outlive the scheduler. Only cancellation
// through submit_fenced/check_cancelled is supported from another thread.
class NetworkTaskScheduler {
public:
    using RepairInput = std::function<RemoteTask(const RemoteTask &, uint32_t)>;
    NetworkTaskScheduler(std::string query, std::filesystem::path tasks, NetworkOptions options,
        SchedulingHooks resources, NetworkSchedulingCallbacks callbacks);
    void initialize(const std::vector<Endpoint> &workers, bool recovering);
    void restore(std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt,
        std::vector<RemoteAttempt> history);
    std::vector<ResultManifest> run(std::vector<RemoteTask> requests, const RepairInput &repair, uint64_t stage_round = 0);
    const std::vector<SchedulingNode> &workers() const { return nodes_; }
    const std::vector<RemoteAttempt> &attempts() const { return history_; }
    void invalidate(const TaskIdentity &identity, const std::string &detail);
    void abandon(bool cancelled);
private:
    void refresh_nodes();
    void record(size_t index, const std::string &state, const std::string &detail = {});
    std::string query_;
    bool initialized_ = false;
    std::filesystem::path task_directory_;
    NetworkOptions options_;
    SchedulingHooks scheduling_;
    NetworkSchedulingCallbacks callbacks_;
    std::vector<SchedulingNode> nodes_;
    std::vector<RemoteAttempt> history_;
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt_;
};
} // namespace cspark
