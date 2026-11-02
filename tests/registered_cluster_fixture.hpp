#pragma once
#include "cspark/master/coordinator.hpp"
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/worker/client.hpp"
#include <condition_variable>
#include <mutex>
#include <thread>
#include <algorithm>
#include <memory>
#include <map>

namespace cspark::test {
// Test-only membership host for in-process and fault-injected Workers. Production
// queries receive the resident master's Registry hooks, never an endpoint list.
class RegisteredWorkers {
public:
    std::shared_ptr<TaskSchedulerImpl> scheduler() const { return scheduler_; }
    explicit RegisteredWorkers(std::vector<Endpoint> endpoints)
        : endpoints_(std::move(endpoints)), registry_(1000, 500, [](const Endpoint &endpoint, const std::string &incarnation) {
            auto inventory = NetworkClient(endpoint, 500).inventory(incarnation);
            // This membership-only fixture has no WorkerRegistrationLoop status
            // transport. Exercise the shared scheduler's supported polling path;
            // resident service fixtures cover acknowledged status notifications.
            inventory.task_status_protocol = 0;
            return inventory;
        }) {
        report();
        heartbeat_ = std::thread([this] {
            std::unique_lock<std::mutex> lock(mutex_);
            while (!stopping_) {
                if (changed_.wait_for(lock, std::chrono::milliseconds(100), [this] { return stopping_; })) break;
                lock.unlock(); report(); lock.lock();
            }
        });
    }
    ~RegisteredWorkers() {
        { std::lock_guard<std::mutex> lock(mutex_); stopping_ = true; }
        changed_.notify_all();
        if (heartbeat_.joinable()) heartbeat_.join();
    }
    SchedulingHooks scheduling() { return registry_.scheduling(); }
private:
    std::shared_ptr<TaskSchedulerImpl> scheduler_ = std::make_shared<TaskSchedulerImpl>();
    void report() {
        for (const auto &endpoint : endpoints_) {
            try {
                NetworkClient client(endpoint, 500);
                const auto incarnation = client.health();
                auto inventory = client.inventory(incarnation);
                // Keep registration and renewal on the same polling-only
                // capability view; this fixture has no status transport.
                inventory.task_status_protocol = 0;
                const auto registration = registry_.register_worker(inventory.worker_id, incarnation, endpoint);
                registry_.heartbeat_report(inventory.worker_id, incarnation, registration, inventory);
            } catch (const std::exception &) {
                // An injected loss stops renewal; the actual Registry expires it.
            }
        }
    }
    std::vector<Endpoint> endpoints_;
    ClusterRegistry registry_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool stopping_ = false;
    std::thread heartbeat_;
};
// Concurrent queries over the same test cluster share one capacity authority.
class RegisteredClusterLease {
protected:
    explicit RegisteredClusterLease(std::vector<Endpoint> endpoints) {
        std::vector<std::string> names;
        for (const auto &endpoint : endpoints) names.push_back(endpoint.str());
        std::sort(names.begin(), names.end());
        std::string key; for (const auto &name : names) key += name + "|";
        static std::mutex clusters_mutex;
        static std::map<std::string, std::weak_ptr<RegisteredWorkers>> clusters;
        std::lock_guard<std::mutex> lock(clusters_mutex);
        cluster_ = clusters[key].lock();
        if (!cluster_) { cluster_ = std::make_shared<RegisteredWorkers>(std::move(endpoints)); clusters[key] = cluster_; }
    }
    std::shared_ptr<TaskSchedulerImpl> scheduler() const { return cluster_->scheduler(); }
    SchedulingHooks scheduling(SchedulingHooks injected) {
        // A complete caller-owned Registry/FIFO authority takes precedence.
        if (injected.discover) return injected;
        auto hooks = cluster_->scheduling();
        if (injected.reserve) {
            auto reserve = hooks.reserve;
            hooks.reserve = [reserve, before = std::move(injected.reserve)](
                const SchedulingWorker &worker, const TaskIdentity &task) {
                return before(worker, task) && reserve(worker, task);
            };
        }
        return hooks;
    }
private:
    std::shared_ptr<RegisteredWorkers> cluster_;
};
class RegisteredCoordinator : private RegisteredClusterLease, public NetworkCoordinator {
public:
    RegisteredCoordinator(std::filesystem::path job, std::vector<Endpoint> workers,
                          NetworkOptions options = {}, SchedulingHooks injected = {})
        : RegisteredClusterLease(std::move(workers)),
          NetworkCoordinator(std::move(job), options, RegisteredClusterLease::scheduling(std::move(injected)), RegisteredClusterLease::scheduler()) {}

};
} // namespace cspark::test
