#include "lemo/master/scheduler_backend.hpp"
#include "lemo/worker/client.hpp"
#include <algorithm>
#include <stdexcept>
#include <unordered_map>

namespace lemo {
NetworkSchedulerBackend::NetworkSchedulerBackend(int timeout_ms, SchedulingHooks resources, bool definitions, bool metadata)
    : broadcast_metadata_(metadata), timeout_ms_(timeout_ms), resources_(std::move(resources)) {
    if(definitions)task_definitions_=NetworkClient::definition_state();
}
void NetworkSchedulerBackend::initialize() {
    if (!resources_.discover || !resources_.valid)
        throw std::invalid_argument("scheduler backend requires registered membership");
    refresh();
}
void NetworkSchedulerBackend::refresh() {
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
            node.task_protocol=found->second->worker.task_protocol;node.worker_id=found->second->worker.worker_id;
            node.scan_preparation_protocol=found->second->worker.scan_preparation_protocol;
            node.task_result_protocol=found->second->worker.task_result_protocol;
            node.task_definition_protocol=found->second->worker.task_definition_protocol;
            node.broadcast_metadata_protocol=found->second->worker.broadcast_metadata_protocol;
            node.remote_protocol=found->second->worker.remote_protocol;
            node.root_lock_identity=found->second->worker.root_lock_identity;
            node.boot_sequence_id=found->second->worker.boot_sequence_id;
            node.boot_generation=found->second->worker.boot_generation;
            node.result_lease_protocol=found->second->worker.result_lease_protocol;
            current.erase(found);
        }
        // Preserve deterministic member order and stable existing node indices.
        for (const auto &candidate:*snapshot) if (current.count(key(candidate.worker))) {
            const auto &worker=candidate.worker;
            nodes_.push_back({worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,candidate.available,false,worker.task_status_updates,worker.task_protocol,worker.worker_id,worker.scan_preparation_protocol,worker.task_result_protocol,worker.task_definition_protocol,worker.broadcast_metadata_protocol,worker.remote_protocol,worker.root_lock_identity,worker.boot_sequence_id,worker.boot_generation,worker.result_lease_protocol});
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
            nodes_.back().task_protocol=worker.task_protocol;nodes_.back().worker_id=worker.worker_id;
            nodes_.back().scan_preparation_protocol=worker.scan_preparation_protocol;
            nodes_.back().remote_protocol=worker.remote_protocol;
            nodes_.back().root_lock_identity=worker.root_lock_identity;
            nodes_.back().boot_sequence_id=worker.boot_sequence_id;
            nodes_.back().boot_generation=worker.boot_generation;
            nodes_.back().result_lease_protocol=worker.result_lease_protocol;
            nodes_.back().task_result_protocol=worker.task_result_protocol;nodes_.back().task_definition_protocol=worker.task_definition_protocol;nodes_.back().broadcast_metadata_protocol=worker.broadcast_metadata_protocol;
            indexed.emplace(key(worker),nodes_.size()-1);
        } else { auto &node=nodes_[found->second];node.schedulable=true;node.slots=worker.slots;node.task_status_updates=worker.task_status_updates;node.task_protocol=worker.task_protocol;node.worker_id=worker.worker_id;node.scan_preparation_protocol=worker.scan_preparation_protocol;node.task_result_protocol=worker.task_result_protocol;node.task_definition_protocol=worker.task_definition_protocol;node.broadcast_metadata_protocol=worker.broadcast_metadata_protocol;node.remote_protocol=worker.remote_protocol;node.root_lock_identity=worker.root_lock_identity;
            node.boot_sequence_id=worker.boot_sequence_id;
            node.boot_generation=worker.boot_generation;
            node.result_lease_protocol=worker.result_lease_protocol;
        }
    }
}
std::vector<size_t> NetworkSchedulerBackend::reclaim_retired(const std::set<size_t> &pinned,
    const std::function<void(const std::vector<size_t> &)> &remap_users) {
    const auto absent=static_cast<size_t>(-1);
    std::vector<size_t> remap(nodes_.size(),absent);
    size_t next=0;
    for (size_t i=0;i<nodes_.size();++i) {
        if (nodes_[i].outputs_lost && !pinned.count(i)) continue;
        remap[i]=next++;
    }
    if (next==nodes_.size()) return {};
    if (remap_users) remap_users(remap);
    for (size_t i=0;i<nodes_.size();++i)
        if (remap[i]!=absent && remap[i]!=i) nodes_[remap[i]]=std::move(nodes_[i]);
    nodes_.resize(next);
    return remap;
}
bool NetworkSchedulerBackend::close_query(size_t index, const std::string &query) {
    return close_query(nodes_.at(index).descriptor(), query);
}
bool NetworkSchedulerBackend::close_query(const SchedulingWorker &worker, const std::string &query) {
    return NetworkClient(worker.endpoint, timeout_ms_).close_query(worker.incarnation, query);
}
std::future<int> NetworkSchedulerBackend::submit_async(size_t index, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed) {
    return submission(index)(task,std::move(acquire),std::move(completed));
}
std::optional<std::chrono::steady_clock::time_point> NetworkSchedulerBackend::submission_wait_deadline(const TaskIdentity &identity) {
    return NetworkClient::definition_wait_deadline(task_definitions_,identity);
}
void NetworkSchedulerBackend::expire_submission_waiter(const TaskIdentity &identity) {
    NetworkClient::expire_definition_waiter(task_definitions_,identity);
}
void NetworkSchedulerBackend::cancel_submission_waiters(const std::set<uint32_t> &stages) {
    NetworkClient::cancel_definition_waiters(task_definitions_,stages);
}
SchedulerBackend::AsyncSubmitter NetworkSchedulerBackend::submission(size_t index) {
    return submission_until(index,std::chrono::steady_clock::time_point::max());
}
SchedulerBackend::AsyncSubmitter NetworkSchedulerBackend::submission_until(size_t index,std::chrono::steady_clock::time_point until) {
    const bool metadata=broadcast_metadata_;const auto node = nodes_.at(index); const auto timeout=timeout_ms_;const auto definitions=node.task_definition_protocol==1?task_definitions_:nullptr;
    return [node,timeout,definitions,until,metadata](const RemoteTask &task, auto acquire, auto completed) {
        if (!node.registration.empty())
            return NetworkClient(node.endpoint,timeout).submit_registered_async(node.incarnation,
                node.registration,node.task_protocol,task,std::move(acquire),std::move(completed),node.scan_preparation_protocol,definitions,until,metadata && node.broadcast_metadata_protocol==1,node.remote_protocol);
        return NetworkClient(node.endpoint,timeout).submit_async(node.incarnation,task,std::move(acquire),std::move(completed));
    };
}

SchedulerBackend::OwnedAsyncSubmitter NetworkSchedulerBackend::owned_submission_until(size_t index,std::chrono::steady_clock::time_point until) {
    const bool metadata=broadcast_metadata_;const auto node=nodes_.at(index);const auto timeout=timeout_ms_;
    const auto definitions=node.task_definition_protocol==1?task_definitions_:nullptr;
    return [node,timeout,definitions,until,metadata](std::shared_ptr<const RemoteTask> task, auto acquire, auto completed) {
        if (!task) throw std::invalid_argument("missing owned submission snapshot");
        if (!node.registration.empty())
            return NetworkClient(node.endpoint,timeout).submit_registered_async(node.incarnation,
                node.registration,node.task_protocol,*task,std::move(acquire),std::move(completed),node.scan_preparation_protocol,
                definitions,until,metadata && node.broadcast_metadata_protocol==1,node.remote_protocol,task);
        return NetworkClient(node.endpoint,timeout).start_submit_async(node.incarnation,*task,
            std::move(acquire),std::move(completed),true,task);
    };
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
} // namespace lemo
