#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/master/coordinator.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <algorithm>
#include <memory>
#include <map>

namespace lemo::test {
inline WorkerInventory polling_worker_inventory(const Endpoint &endpoint,const std::string &incarnation) {
    auto inventory = NetworkClient(endpoint,500).inventory(incarnation);
    inventory.task_status_protocol = 0;
    return inventory;
}

inline void install_polling_worker_registration(ClusterRegistry &registry,WorkerServer &worker) {
    worker.set_cluster_registration("");
    const auto sequence = worker.begin_cluster_registration();
    const auto registration = registry.register_worker(worker.worker_id(),worker.incarnation(),worker.endpoint());
    worker.set_cluster_registration(registration,sequence);
    registry.heartbeat_report(worker.worker_id(),worker.incarnation(),registration,
        polling_worker_inventory(worker.endpoint(),worker.incarnation()));
}

// Test-only membership host for in-process and fault-injected Workers. Production
// queries receive the resident master's Registry hooks, never an endpoint list.
class RegisteredWorkers {
public:
    std::shared_ptr<TaskSchedulerImpl> scheduler() const { return scheduler_; }
    explicit RegisteredWorkers(std::vector<Endpoint> endpoints)
        : endpoints_(std::move(endpoints)), registry_(1000, 500, polling_worker_inventory) {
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
// The production resident Cluster service routes metadata to its Coordinator.
// Direct-Coordinator fixtures install the same typed RPC at a private endpoint.
class RegisteredShuffleMetadata : private wire::Cluster::CallbackService {
protected:
    // Runs on the test RPC host after selection, before a Worker can consume
    // this page. Concurrent requests may invoke the observer concurrently.
    using BeforeReply = std::function<void(NetworkCoordinator &, const ShuffleMetadataPage &)>;
    using ObserveRead = std::function<void(const RemoteShuffleRead &, const ShuffleMetadataPage &)>;
    explicit RegisteredShuffleMetadata(const std::filesystem::path &job, BeforeReply before_reply = {},
            ObserveRead observe_read = {})
        : before_reply_(std::move(before_reply)), observe_read_(std::move(observe_read)),
          transport_({"127.0.0.1",0},"127.0.0.1",job.parent_path()/(job.filename().string()+"-metadata-rpc"),ServerOptions{128,32,2}) {
        transport_.add_service(this);transport_.start();
    }
    NetworkOptions metadata_options(NetworkOptions options) const {
        if(!options.shuffle_metadata_endpoint.port)options.shuffle_metadata_endpoint=transport_.endpoint();return options;
    }
    void metadata_bind(NetworkCoordinator *coordinator) {coordinator_.store(coordinator);}
    void metadata_stop() {transport_.stop();transport_.join();coordinator_.store(nullptr);}
private:
    grpc::ServerUnaryReactor *CheckShuffleOutput(grpc::CallbackServerContext *context,
        const wire::ShuffleBlockIdentity *request,wire::ShuffleOutputStatus *response) override {
        return transport_.dispatch(context,[this,request,response] {
            auto *coordinator=coordinator_.load();
            if(!coordinator)throw std::runtime_error("test metadata Coordinator unavailable");
            response->set_state(static_cast<uint32_t>(coordinator->check_shuffle_output(protobuf::from_wire(*request))));
        });
    }
    grpc::ServerUnaryReactor *ShuffleMetadata(grpc::CallbackServerContext *context,
        const wire::ShuffleMetadataRequest *request,wire::ShuffleMetadataPage *response) override {
        return transport_.dispatch(context,[this,request,response] {
            auto *coordinator=coordinator_.load();
            if(!coordinator)throw std::runtime_error("test metadata Coordinator unavailable");
            const ShuffleMetadataRequest lookup{request->query(),protobuf::from_wire(request->read()),request->offset(),request->count()};
            const auto page=coordinator->shuffle_metadata(lookup);
            if (observe_read_) observe_read_(lookup.read, page);
            if (before_reply_) before_reply_(*coordinator, page);
            response->set_snapshot(page.snapshot);response->set_offset(page.offset);response->set_total(page.total);
            for(const auto &block:page.blocks)*response->add_blocks()=protobuf::to_wire(block);
        });
    }
    const BeforeReply before_reply_;
    const ObserveRead observe_read_;
    NetworkServer transport_;
    std::atomic<NetworkCoordinator *> coordinator_{nullptr};
};
// For fixtures that already own a Registry and shared scheduler authority.
class MetadataCoordinator : private RegisteredShuffleMetadata, public NetworkCoordinator {
public:
    MetadataCoordinator(std::filesystem::path job,NetworkOptions options,SchedulingHooks hooks,
                        std::shared_ptr<TaskSchedulerImpl> scheduler,
                        std::shared_ptr<SqlExecutionDomain> domain = {}, bool preparation = false)
        : RegisteredShuffleMetadata(job),NetworkCoordinator(std::move(job),metadata_options(options),std::move(hooks),std::move(scheduler),
            {}, {}, std::move(domain), preparation) {metadata_bind(this);}
    ~MetadataCoordinator() {request_cancel();metadata_stop();}
};
class RegisteredCoordinator : private RegisteredClusterLease, private RegisteredShuffleMetadata, public NetworkCoordinator {
public:
    RegisteredCoordinator(std::filesystem::path job, std::vector<Endpoint> workers,
                          NetworkOptions options = {}, SchedulingHooks injected = {}, BeforeReply before_reply = {},
                          ObserveRead observe_read = {})
        : RegisteredClusterLease(std::move(workers)),RegisteredShuffleMetadata(job, std::move(before_reply), std::move(observe_read)),
          NetworkCoordinator(std::move(job), metadata_options(options), RegisteredClusterLease::scheduling(std::move(injected)), RegisteredClusterLease::scheduler()) {metadata_bind(this);}
    ~RegisteredCoordinator() {request_cancel();metadata_stop();}
};
} // namespace lemo::test
