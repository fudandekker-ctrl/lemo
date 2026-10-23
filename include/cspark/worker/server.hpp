#pragma once
#include "cspark/transport/server.hpp"
#include "cspark/protocol/remote_task.hpp"
#include <atomic>

namespace cspark {
using TablePublisher = std::function<void(const std::filesystem::path &, const RemoteTableWrite &, const std::atomic<bool> *)>;
using TableReleaseCheck = std::function<void(const std::filesystem::path &, const RemoteTableWrite &)>;
using NativeTableWriter = std::function<void(const std::filesystem::path &, const TaskIdentity &, const std::string &, const std::atomic<bool> *)>;
// Worker identity, admission, attempts, input preparation, execution, publication and cleanup.
// Uses the common server for network I/O; owns its shared DuckDB instance through WorkerNode.
class WorkerServer {
public:
    WorkerServer(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                 TablePublisher publisher = {}, TableReleaseCheck release_check = {}, TableReleaseCheck reconcile = {}, NativeTableWriter native_writer = {});
    ~WorkerServer();
    WorkerServer(const WorkerServer &) = delete;
    WorkerServer &operator=(const WorkerServer &) = delete;
    Endpoint endpoint() const;
    std::string incarnation() const;
    std::string worker_id() const;
    void set_cluster_registration(const std::string &registration);
    void publish(const std::string &key, const std::filesystem::path &file);
    void start();
    void wait();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
