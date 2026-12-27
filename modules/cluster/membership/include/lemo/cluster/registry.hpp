#pragma once
#include "lemo/cluster/resources.hpp"
#include "lemo/cluster/scheduling_signal.hpp"
#include "lemo/common/cancellation.hpp"
#include <future>
#include <atomic>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <condition_variable>
#include <thread>

namespace lemo {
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
    using InventoryReader = std::function<WorkerInventory(const Endpoint &, const std::string &)>;
    // The default reader verifies the exact remote process. Injected readers
    // model Worker responses in isolated control-plane fixtures.
    explicit ClusterRegistry(int lease_ms = 60000, int rpc_timeout_ms = 500, InventoryReader inventory_reader = {},
                             std::string result_root_sha256 = {});
    ~ClusterRegistry();
    int lease_ms() const { return lease_ms_; }
    std::string register_worker(const std::string &id, const std::string &incarnation, const Endpoint &endpoint);
    void heartbeat(const std::string &id, const std::string &incarnation, const std::string &registration);
    SchedulingWorker task_status_sender(const std::string &id,const std::string &incarnation,const std::string &registration);
    // Push inventory on the established registration; no reverse RPC on this path.
    bool heartbeat_report(const std::string &id, const std::string &incarnation,
                          const std::string &registration, WorkerInventory inventory);
    void drain(const std::string &id, bool enabled);
    std::vector<ClusterMember> members();
    bool maintenance_available(uint32_t percent);
    std::pair<uint64_t,uint64_t> maintenance_slots(uint32_t percent);
    SchedulingHooks scheduling(std::optional<uint32_t> maintenance_percent = std::nullopt);
    std::string describe();
    void watch_query_drain(const SchedulingWorker &, const std::string &, std::function<void()>);
private:
    struct DrainWatch {
        SchedulingWorker worker;
        std::string query;
        std::vector<std::function<void()>> confirmed;
        bool running=false;
    };
    std::map<std::string,DrainWatch> drain_watches_;
    std::set<std::pair<std::chrono::steady_clock::time_point,std::string>> drain_due_;
    struct Reservation { std::string query; bool maintenance = false; };
    struct Record {
        ClusterMember member;
        std::shared_ptr<void> channel_peer;
        bool draining = false;
        std::chrono::steady_clock::time_point seen;
        std::map<std::string, Reservation> reservations;
        std::unordered_set<std::string> active_keys;
        // Suppress stale activity until an inventory after terminal observation
        // proves absence; pre-submit empty snapshots cannot retire this fence.
        std::unordered_map<std::string, uint64_t> completed_keys;
        uint32_t occupied_count = 0;
        std::set<std::string> closing_queries;
        std::string last_cleanup_query;
        bool reports = false, cleanup_running = false;
        std::chrono::steady_clock::time_point cleanup_due;
    };
    int lease_ms_, rpc_timeout_ms_;
    InventoryReader inventory_reader_;
    const std::string result_root_sha256_;
    std::shared_ptr<SchedulingSignal> changes_ = std::make_shared<SchedulingSignal>();
    SchedulingMutex<std::mutex> mutex_;
    std::map<std::string, Record> records_;
    using Clock = std::chrono::steady_clock;
    // Exactly one deadline per identity, including bounded lost-record retention.
    std::set<std::pair<Clock::time_point, std::string>> deadlines_, cleanup_;
    std::unordered_map<std::string, std::string> endpoints_, registrations_;
    struct MaintenanceSignal {
        std::atomic<uint64_t> version{0};
        std::mutex mutex;
        std::condition_variable changed;
        void notify() {
            {std::lock_guard<std::mutex> lock(mutex);++version;}
            changed.notify_all();
        }
    };
    // Completion callbacks retain only this independent wake state.
    std::shared_ptr<MaintenanceSignal> maintenance_wake_=std::make_shared<MaintenanceSignal>();
    CancellationSource maintenance_stop_;
    struct PendingClose {
        SchedulingWorker worker;
        std::string query,watch;
        std::vector<std::function<void()>> callbacks;
        std::future<std::string> reply;
        std::exception_ptr error;
        bool launched=false,closed=false;
    };
    std::vector<std::shared_ptr<PendingClose>> pending_closes_;
    static constexpr size_t close_limit_=8;
    std::vector<std::thread> maintenance_;
    bool stopping_ = false;
    size_t registrations_inflight_ = 0;
    uint64_t membership_revision_ = 1;
    static constexpr size_t member_limit_ = 65536;
    void membership_changed() { ++membership_revision_; mutex_.request_notification(); }
    void expire_locked();
    void renew_locked(Record &record);
    void schedule_cleanup_locked(Record &record);
    void maintain();
    Record *find_locked(const SchedulingWorker &worker);
    static uint32_t occupied(const Record &record);
    bool maintenance_available_locked(uint32_t percent) const;
    std::pair<uint64_t,uint64_t> maintenance_slots_locked(uint32_t percent) const;
    bool reserve(const SchedulingWorker &, const TaskIdentity &, std::optional<uint32_t> maintenance_percent);
    void update_inventory(Record &, WorkerInventory);
    void erase_reservation(Record &, const std::string &);
    void erase_query_reservations(Record &, const std::string &);
    void release(const SchedulingWorker &, const TaskIdentity &);
    void completed(const SchedulingWorker &, const TaskIdentity &, uint64_t);
    bool valid(const SchedulingWorker &);
    void finish_query(const SchedulingWorker &, const std::string &, bool);
};
} // namespace lemo
