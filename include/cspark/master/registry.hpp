#pragma once
#include "cspark/protocol/cluster.hpp"
#include "cspark/master/resources.hpp"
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
    SchedulingWorker task_status_sender(const std::string &id,const std::string &incarnation,const std::string &registration);
    void drain(const std::string &id, bool enabled);
    std::vector<ClusterMember> members();
    SchedulingHooks scheduling();
    std::string describe();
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
    bool reserve_prioritized(const SchedulingWorker &, const TaskIdentity &, const std::vector<SchedulingPredecessor> &);
    bool reserve_prioritized_view(const SchedulingWorker &, const TaskIdentity &, const SchedulingPredecessorView &);
    void release(const SchedulingWorker &, const TaskIdentity &);
    bool valid(const SchedulingWorker &);
    void finish_query(const SchedulingWorker &, const std::string &, bool);
};
// Returns true when the command is handled; query commands belong to QueryService.
bool handle_membership_request(ClusterRegistry &, const std::string &, std::string &response);
} // namespace cspark
