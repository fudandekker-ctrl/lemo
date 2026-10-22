#pragma once
#include "cspark/runtime/network.hpp"
#include <map>
#include <mutex>
#include <set>

namespace cspark {
struct ClusterMember {
    std::string worker_id;
    SchedulingWorker worker;
    WorkerInventory inventory;
    std::string state;
    uint32_t reserved = 0, occupied = 0;
};
// Single-authority, in-memory membership. Monotonic time governs all leases.
class ClusterRegistry {
public:
    explicit ClusterRegistry(int lease_ms = 5000, int rpc_timeout_ms = 500);
    std::string register_worker(const std::string &id, const std::string &incarnation, const Endpoint &endpoint);
    void heartbeat(const std::string &id, const std::string &incarnation, const std::string &registration);
    void drain(const std::string &id, bool enabled);
    std::vector<ClusterMember> members();
    SchedulingHooks scheduling();
private:
    struct Reservation { std::string query; };
    struct Record {
        ClusterMember member;
        bool draining = false;
        std::chrono::steady_clock::time_point seen;
        std::map<std::string, Reservation> reservations;
        std::set<std::string> closing_queries;
    };
    int lease_ms_, rpc_timeout_ms_;
    std::mutex mutex_;
    std::map<std::string, Record> records_;
    void expire_locked();
    Record *find_locked(const SchedulingWorker &worker);
    static uint32_t occupied(const Record &record);
    bool reserve(const SchedulingWorker &, const TaskIdentity &);
    void release(const SchedulingWorker &, const TaskIdentity &);
    bool valid(const SchedulingWorker &);
    void finish_query(const SchedulingWorker &, const std::string &, bool);
};
std::string cluster_request(const std::string &body);
// Returns true when the command is handled; query commands belong to QueryService.
bool handle_membership_request(ClusterRegistry &, const std::string &, std::string &response);
class WorkerRegistration {
public:
    WorkerRegistration(Endpoint coordinator, NetworkServer &worker, int interval_ms = 500);
    ~WorkerRegistration();
    WorkerRegistration(const WorkerRegistration &) = delete;
    WorkerRegistration &operator=(const WorkerRegistration &) = delete;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
