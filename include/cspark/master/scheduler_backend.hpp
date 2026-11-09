#pragma once
#include "cspark/master/scheduling.hpp"
#include <chrono>
#include <future>
#include <memory>
#include <set>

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
    bool task_status_updates = false;
    uint32_t task_protocol = 0;
    std::string worker_id = {};
    uint32_t scan_preparation_protocol = 0;
    uint32_t task_result_protocol = 0;
    SchedulingWorker descriptor() const { return {endpoint, incarnation, registration, slots, task_status_updates, task_protocol, worker_id, scan_preparation_protocol, task_result_protocol}; }
};
// Spark SchedulerBackend boundary: membership/offers and task transport, without
// TaskSet policy. Called by the owning scheduler's event pump and cleanup.
class SchedulerBackend {
public:
    using AsyncSubmitter = std::function<std::future<int>(const RemoteTask &,
        std::function<std::shared_ptr<void>()>, std::function<void()>)>;
    virtual ~SchedulerBackend() = default;
    virtual void initialize() = 0;
    virtual void refresh() = 0;
    // Control-thread safe point. The caller pins all TaskSet/in-flight users;
    // remap_users installs indices before the nonthrowing compaction; prepare
    // allocations before modifying users so failure leaves both sides unchanged.
    // Production async closures own immutable descriptors, never these indices.
    virtual std::vector<size_t> reclaim_retired(const std::set<size_t> &,
        const std::function<void(const std::vector<size_t> &)> & = {}) { return {}; }
    virtual std::vector<SchedulingNode> &workers() = 0;
    // True confirms all work for this query closed on the exact incarnation;
    // false means draining. Exceptions mean unknown. No resource-ledger changes.
    virtual bool close_query(size_t worker, const std::string &query) = 0;
    virtual bool close_query(const SchedulingWorker &worker, const std::string &query) {
        auto &nodes = workers();
        for (size_t i = 0; i < nodes.size(); ++i)
            if (nodes[i].endpoint.str() == worker.endpoint.str() && nodes[i].incarnation == worker.incarnation &&
                nodes[i].registration == worker.registration) return close_query(i, query);
        throw std::runtime_error("query cleanup Worker no longer retained by Backend");
    }
    // 0: accepted; 1: definitely not admitted (no earlier unknown send);
    // 2: admission unknown. Later Busy/local fencing cannot erase uncertainty.
    virtual std::future<int> submit_async(size_t, const RemoteTask &,
        std::function<std::shared_ptr<void>()>, std::function<void()>) = 0;
    virtual AsyncSubmitter submission(size_t worker) {
        // Custom backends are pinned until start/reply futures have drained.
        return [this,worker](const RemoteTask &task, auto acquire, auto completed) {
            return submit_async(worker,task,std::move(acquire),std::move(completed));
        };
    }
    virtual std::future<RemoteStatus> status_async(size_t, const TaskIdentity &,
        std::function<void()>) = 0;
    virtual std::future<RemoteStatus> retire_async(size_t, const TaskIdentity &, bool,
        std::function<void()>) = 0;
};
class NetworkSchedulerBackend final : public SchedulerBackend {
public:
    NetworkSchedulerBackend(int timeout_ms, SchedulingHooks resources);
    void initialize() override;
    void refresh() override;
    std::vector<size_t> reclaim_retired(const std::set<size_t> &pinned,
        const std::function<void(const std::vector<size_t> &)> &remap_users = {}) override;
    std::vector<SchedulingNode> &workers() override { return nodes_; }
    bool close_query(size_t worker, const std::string &query) override;
    bool close_query(const SchedulingWorker &worker, const std::string &query) override;
    std::future<int> submit_async(size_t worker, const RemoteTask &task,
        std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed) override;
    AsyncSubmitter submission(size_t worker) override;
    std::future<RemoteStatus> status_async(size_t worker, const TaskIdentity &identity,
        std::function<void()> completed) override;
    std::future<RemoteStatus> retire_async(size_t worker, const TaskIdentity &identity, bool fetch_status,
        std::function<void()> completed) override;
private:
    int timeout_ms_;
    uint64_t membership_revision_ = 0;
    SchedulingHooks resources_;
    std::vector<SchedulingNode> nodes_;
};
} // namespace cspark
