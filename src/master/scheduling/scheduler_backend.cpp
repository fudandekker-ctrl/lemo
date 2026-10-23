#include "cspark/master/scheduler_backend.hpp"
#include "cspark/worker/client.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
NetworkSchedulerBackend::NetworkSchedulerBackend(int timeout_ms, SchedulingHooks resources)
    : timeout_ms_(timeout_ms), resources_(std::move(resources)) {}
void NetworkSchedulerBackend::initialize(const std::vector<Endpoint> &workers, bool recovering) {
    for (const auto &endpoint : workers) {
        try {
            NetworkClient client(endpoint, timeout_ms_);
            const auto incarnation = client.health();
            nodes_.push_back({endpoint, incarnation, true, client.capacity(incarnation).slots});
        } catch (const NetworkError &) { nodes_.push_back({endpoint, {}, false}); }
    }
    refresh();
    if (!recovering && !resources_.discover &&
        std::none_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }))
        throw std::runtime_error("network coordinator: no reachable workers");
}
void NetworkSchedulerBackend::refresh() {
    if (!resources_.discover) return;
    for (auto &node : nodes_) node.schedulable = false;
    for (const auto &worker : resources_.discover()) {
        auto found = std::find_if(nodes_.begin(), nodes_.end(), [&](const auto &node) {
            return node.endpoint.str() == worker.endpoint.str() && node.incarnation == worker.incarnation &&
                node.registration == worker.registration;
        });
        if (found == nodes_.end()) nodes_.push_back({worker.endpoint, worker.incarnation, true, worker.slots, worker.registration, true});
        else { found->schedulable = true; found->slots = worker.slots; }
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
} // namespace cspark
