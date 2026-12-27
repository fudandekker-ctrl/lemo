#pragma once
#include "lemo/protocol/worker_resources.hpp"
#include <atomic>
#include <condition_variable>
#include <filesystem>
#include <functional>
#include <mutex>
#include <thread>

namespace lemo::worker_detail {
// Configuration transaction owner. Borrows Worker state synchronization; callbacks
// never expose Attempt containers or transfer engine/Task ownership.
class ResourceConfiguration {
public:
    struct Hooks {
        std::function<bool()> managed; // Both predicates run under state locking.
        std::function<bool()> drained;
        std::function<void(const WorkerResourceConfig &)> configure; // Outside state locking.
        std::function<void(uint32_t)> grow_threads; // Under state locking.
    };
    ResourceConfiguration(std::filesystem::path root,std::mutex &state,std::condition_variable &changed,
        const std::atomic<bool> &stopping,Hooks,const std::function<WorkerResourceConfig()> &environment,
        std::size_t receipt_limit = 4096);
    ~ResourceConfiguration();
    ResourceConfiguration(const ResourceConfiguration &)=delete;
    ResourceConfiguration &operator=(const ResourceConfiguration &)=delete;
    // Startup only, after the execution instance accepts effective configuration.
    void initialize();
    WorkerResourceStatus snapshot() const;
    WorkerResourceStatus update(uint64_t expected,const std::string &id,const WorkerResourceConfig &target);
    // State lock (or exclusive startup) is required for these read/notification calls.
    const WorkerResourceStatus &status_locked() const {return resource_status_;}
    bool ready_locked() const;
    uint32_t slots_locked() const {return resource_status_.effective.slots;}
    void registration_cleared_locked();
    void confirm_locked(uint64_t revision,const std::string &update_id);
    // Worker sets stopping_ and wakes the borrowed condition variable first;
    // join outside state locking, after transport drains, before Task threads join.
    void join();
private:
    void save_resources(const WorkerResourceStatus &);
    void apply_resources(bool drain);
    std::filesystem::path root_;
    std::mutex &mutex_;
    std::condition_variable &task_ready_;
    const std::atomic<bool> &stopping_;
    Hooks hooks_;
    WorkerResourceStatus resource_status_;
    std::mutex resource_request_mutex_;
    const std::size_t receipt_limit_;
    std::size_t receipt_count_ = 0;
    std::thread resource_thread_;
    std::string master_observed_request_;
};
} // namespace lemo::worker_detail
