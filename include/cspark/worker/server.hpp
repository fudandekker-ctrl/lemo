#pragma once
#include "cspark/transport/server.hpp"
#include "cspark/protocol/remote_task.hpp"
#include <atomic>

namespace cspark {
using TableReleaseCheck = std::function<void(const std::filesystem::path &, const RemoteTableWrite &)>;
// Worker identity, admission, attempts, input preparation, execution, publication and cleanup.
// Uses the common server for network I/O; owns its DuckDB resource instances through WorkerNode.
class WorkerServer {
public:
    WorkerServer(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                 TableReleaseCheck release_check = {}, TableReleaseCheck reconcile = {});
    ~WorkerServer();
    WorkerServer(const WorkerServer &) = delete;
    WorkerServer &operator=(const WorkerServer &) = delete;
    Endpoint endpoint() const;
    std::string incarnation() const;
    std::string worker_id() const;
    WorkerInventory inventory_value() const;
    uint64_t resource_revision() const;
    std::string resource_update_id() const;
    void confirm_resource_revision(uint64_t revision, const std::string &registration, const std::string &update_id = {});
    uint64_t begin_cluster_registration();
    void set_cluster_registration(const std::string &registration, uint64_t request_sequence = 0);
    void set_task_status_callback(std::function<void()> callback);
    std::vector<TaskStatusUpdate> task_status_updates(const std::string &registration, size_t maximum = 64);
    void acknowledge_task_status(const std::string &registration, const std::vector<TaskStatusUpdate> &updates);
    void publish(const std::string &key, const std::filesystem::path &file);
    void start();
    void wait();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
