#pragma once
#include "cspark/master/scheduling.hpp"
#include <chrono>

namespace cspark {
struct SchedulingNode {
    Endpoint endpoint;
    std::string incarnation;
    bool alive = true;
    uint32_t slots = 0;
    std::string registration = {};
    bool schedulable = true;
    // Confirmed membership/session loss, distinct from transport quarantine.
    bool outputs_lost = false;
    SchedulingWorker descriptor() const { return {endpoint, incarnation, registration, slots}; }
};
// Spark SchedulerBackend boundary: membership/offers and task transport, without
// TaskSet policy. Called by the owning scheduler's event pump and cleanup.
class SchedulerBackend {
public:
    virtual ~SchedulerBackend() = default;
    virtual void initialize(const std::vector<Endpoint> &workers, bool recovering) = 0;
    virtual void refresh() = 0;
    virtual std::vector<SchedulingNode> &workers() = 0;
    virtual void submit(size_t worker, const RemoteTask &task) = 0;
    virtual RemoteStatus status(size_t worker, const TaskIdentity &identity) = 0;
    virtual void cancel(size_t worker, const TaskIdentity &identity) = 0;
    // True confirms all work for this query closed on the exact incarnation;
    // false means draining. Exceptions mean unknown. No resource-ledger changes.
    virtual bool close_query(size_t worker, const std::string &query) = 0;
};
class NetworkSchedulerBackend final : public SchedulerBackend {
public:
    NetworkSchedulerBackend(int timeout_ms, SchedulingHooks resources);
    void initialize(const std::vector<Endpoint> &workers, bool recovering) override;
    void refresh() override;
    std::vector<SchedulingNode> &workers() override { return nodes_; }
    void submit(size_t worker, const RemoteTask &task) override;
    RemoteStatus status(size_t worker, const TaskIdentity &identity) override;
    void cancel(size_t worker, const TaskIdentity &identity) override;
    bool close_query(size_t worker, const std::string &query) override;
private:
    int timeout_ms_;
    SchedulingHooks resources_;
    std::vector<SchedulingNode> nodes_;
    std::chrono::steady_clock::time_point next_probe_;
    std::vector<unsigned> probe_failures_;
};
} // namespace cspark
