#include "cspark/master/scheduler_backend.hpp"
#include "cspark/worker/client.hpp"
#include <algorithm>
#include <stdexcept>
#include <unordered_map>

namespace cspark {
NetworkSchedulerBackend::NetworkSchedulerBackend(int timeout_ms, SchedulingHooks resources)
    : timeout_ms_(timeout_ms), resources_(std::move(resources)) {}
void NetworkSchedulerBackend::initialize(const std::vector<Endpoint> &workers, bool recovering) {
    for (const auto &endpoint : workers) {
        try {
            NetworkClient client(endpoint, timeout_ms_);
            const auto incarnation = client.health();
            const auto capacity = client.capacity(incarnation);
            const auto inventory = client.inventory(incarnation);
            nodes_.push_back({endpoint, incarnation, true, capacity.slots});
            nodes_.back().task_protocol = inventory.task_protocol;
        } catch (const NetworkError &) { nodes_.push_back({endpoint, {}, false}); }
    }
    refresh();
    if (!recovering && !resources_.discover &&
        std::none_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }))
        throw std::runtime_error("network coordinator: no reachable workers");
}
void NetworkSchedulerBackend::refresh() {
    if (!resources_.discover) {
        const auto now = std::chrono::steady_clock::now();
        if (now < next_probe_) return;
        next_probe_ = now + std::chrono::seconds(1);
        probe_failures_.resize(nodes_.size(), 0);
        const auto count = nodes_.size();
        for (size_t i = 0; i < count; ++i) {
            if (nodes_[i].incarnation.empty()) continue;
            // Probe the newest session at each address; keep old sessions fenced.
            if (std::any_of(nodes_.begin() + i + 1, nodes_.end(), [&](const auto &node) {
                    return node.endpoint.str() == nodes_[i].endpoint.str(); })) continue;
            try {
                NetworkClient client(nodes_[i].endpoint, timeout_ms_);
                const auto incarnation = client.health();
                probe_failures_[i] = 0;
                if (incarnation == nodes_[i].incarnation) continue;
                nodes_[i].outputs_lost = true;
                nodes_[i].alive = false;
                // A new process at the same address has distinct output ownership.
                if (std::any_of(nodes_.begin(), nodes_.end(), [&](const auto &node) {
                        return node.endpoint.str() == nodes_[i].endpoint.str() && node.incarnation == incarnation;
                    })) continue;
                const auto capacity = client.capacity(incarnation);
                const auto inventory = client.inventory(incarnation);
                nodes_.push_back({nodes_[i].endpoint, incarnation, true, capacity.slots});
                nodes_.back().task_protocol = inventory.task_protocol;
            } catch (const NetworkError &) {
                // Direct endpoints have no Registry lease. Declare loss only
                // after three consecutive periodic health failures, never from
                // a task/file timeout alone. Reservations are not released here.
                if (++probe_failures_[i] >= 3) {
                    nodes_[i].outputs_lost = true;
                    nodes_[i].alive = false;
                }
            }
        }
        return;
    }
    if (resources_.membership_snapshot) {
        auto snapshot=resources_.membership_snapshot(membership_revision_);
        if (!snapshot) return;
        const auto key=[](const auto &node) { return node.endpoint.str()+"|"+node.incarnation+"|"+node.registration; };
        std::unordered_map<std::string,const SchedulingCandidate *> current;
        current.reserve(snapshot->size());
        for (const auto &candidate:*snapshot) current.emplace(key(candidate.worker),&candidate);
        for (auto &node:nodes_) {
            auto found=current.find(key(node));
            if (found==current.end()) {node.schedulable=false;node.outputs_lost=true;node.alive=false;continue;}
            node.schedulable=found->second->available;node.slots=found->second->worker.slots;
            node.task_status_updates=found->second->worker.task_status_updates;
            node.task_protocol=found->second->worker.task_protocol;
            current.erase(found);
        }
        // Preserve deterministic member order and stable existing node indices.
        for (const auto &candidate:*snapshot) if (current.count(key(candidate.worker))) {
            const auto &worker=candidate.worker;
            nodes_.push_back({worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,candidate.available,false,worker.task_status_updates,worker.task_protocol});
        }
        return;
    }
    for (auto &node : nodes_) {
        node.schedulable = false;
        if (resources_.valid && !resources_.valid(node.descriptor())) {
            node.outputs_lost = true;
            node.alive = false;
        }
    }
    const auto key=[](const auto &node) { return node.endpoint.str()+"|"+node.incarnation+"|"+node.registration; };
    std::unordered_map<std::string,size_t> indexed;
    indexed.reserve(nodes_.size());
    for (size_t i=0;i<nodes_.size();++i) indexed.emplace(key(nodes_[i]),i);
    for (const auto &worker : resources_.discover()) {
        const auto found=indexed.find(key(worker));
        if (found == indexed.end()) {
            nodes_.push_back({worker.endpoint, worker.incarnation, true, worker.slots, worker.registration, true});
            nodes_.back().task_status_updates=worker.task_status_updates;
            nodes_.back().task_protocol=worker.task_protocol;
            indexed.emplace(key(worker),nodes_.size()-1);
        } else { auto &node=nodes_[found->second];node.schedulable=true;node.slots=worker.slots;node.task_status_updates=worker.task_status_updates;node.task_protocol=worker.task_protocol; }
    }
}
void NetworkSchedulerBackend::submit(size_t index, const RemoteTask &task) {
    const auto &node = nodes_.at(index);
    NetworkClient(node.endpoint, timeout_ms_).submit(node.incarnation, task);
}
RemoteStatus NetworkSchedulerBackend::status(size_t index, const TaskIdentity &identity) {
    const auto &node = nodes_.at(index);
    return NetworkClient(node.endpoint, timeout_ms_).status(node.incarnation, identity);
}
void NetworkSchedulerBackend::cancel(size_t index, const TaskIdentity &identity) {
    const auto &node = nodes_.at(index);
    NetworkClient(node.endpoint, timeout_ms_).cancel(node.incarnation, identity);
}
bool NetworkSchedulerBackend::close_query(size_t index, const std::string &query) {
    const auto &node = nodes_.at(index);
    return NetworkClient(node.endpoint, timeout_ms_).close_query(node.incarnation, query);
}
std::function<void()> NetworkSchedulerBackend::send(size_t index, RemoteTask task) {
    const auto node = nodes_.at(index); const auto timeout = timeout_ms_;
    return [node, timeout, task = std::move(task)] { NetworkClient(node.endpoint, timeout).submit(node.incarnation, task); };
}
std::function<RemoteStatus()> NetworkSchedulerBackend::fetch_status(size_t index, TaskIdentity identity) {
    const auto node = nodes_.at(index); const auto timeout = timeout_ms_;
    return [node, timeout, identity = std::move(identity)] { return NetworkClient(node.endpoint, timeout).status(node.incarnation, identity); };
}
std::function<void()> NetworkSchedulerBackend::send_cancel(size_t index, TaskIdentity identity) {
    const auto node = nodes_.at(index); const auto timeout = timeout_ms_;
    return [node, timeout, identity = std::move(identity)] { NetworkClient(node.endpoint, timeout).cancel(node.incarnation, identity); };
}
std::future<int> NetworkSchedulerBackend::submit_async(size_t index, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed) {
    const auto node = nodes_.at(index);
    return NetworkClient(node.endpoint, timeout_ms_).submit_async(node.incarnation, task, std::move(acquire), std::move(completed));
}
std::future<RemoteStatus> NetworkSchedulerBackend::status_async(size_t index, const TaskIdentity &identity,
    std::function<void()> completed) {
    const auto node = nodes_.at(index);
    return NetworkClient(node.endpoint, timeout_ms_).status_async(node.incarnation, identity, std::move(completed));
}
std::future<RemoteStatus> NetworkSchedulerBackend::retire_async(size_t index, const TaskIdentity &identity,
    bool fetch_status, std::function<void()> completed) {
    const auto node = nodes_.at(index);
    return NetworkClient(node.endpoint, timeout_ms_).retire_async(node.incarnation, identity, fetch_status, std::move(completed));
}
} // namespace cspark
