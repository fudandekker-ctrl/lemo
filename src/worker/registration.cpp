#include "cspark/protocol/cluster.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/worker/registration.hpp"
#include "../protocol/cluster_detail.hpp"
#include <condition_variable>
#include <thread>

namespace cspark {
using namespace cluster_protocol;
struct WorkerRegistration::Impl {
    Endpoint coordinator, endpoint;
    std::string worker_id, incarnation;
    int interval;
    std::mutex mutex;
    std::condition_variable wake;
    bool stopping=false;
    std::thread thread;
    Impl(Endpoint address,WorkerServer &worker,int ms)
        : coordinator(std::move(address)),endpoint(worker.endpoint()),worker_id(worker.worker_id()),incarnation(worker.incarnation()),interval(ms) {
        require(interval>=50 && interval<=60000 && !worker_id.empty(),"invalid heartbeat configuration");
        worker.set_cluster_registration("");
        thread=std::thread([this, &worker] {
            std::string registration;
            while (true) {
                { std::lock_guard<std::mutex> lock(mutex); if (stopping) break; }
                try {
                    const auto resource_revision=worker.resource_revision();
                    const auto update_id=worker.resource_update_id();
                    std::ostringstream body;
                    if (registration.empty()) {
                        body << "register " << std::quoted(worker_id) << ' ' << std::quoted(incarnation) << ' ' << std::quoted(endpoint.str());
                        std::istringstream response(RpcClient(coordinator,1000).service(cluster_request(body.str())));
                        response >> std::quoted(registration); require(bool(response) && !registration.empty(),"invalid registration reply");
                        worker.set_cluster_registration(registration);
                    } else {
                        body << "heartbeat " << std::quoted(worker_id) << ' ' << std::quoted(incarnation) << ' ' << std::quoted(registration);
                        require(RpcClient(coordinator,1000).service(cluster_request(body.str()))=="accepted","invalid heartbeat reply");
                    }
                    worker.confirm_resource_revision(resource_revision,registration,update_id);
                } catch (const std::exception &) { registration.clear(); worker.set_cluster_registration(""); }
                std::unique_lock<std::mutex> lock(mutex);
                if (wake.wait_for(lock,std::chrono::milliseconds(interval),[this] { return stopping; })) break;
            }
        });
    }
    ~Impl() { { std::lock_guard<std::mutex> lock(mutex); stopping=true; } wake.notify_all(); if (thread.joinable()) thread.join(); }
};
WorkerRegistration::WorkerRegistration(Endpoint coordinator,WorkerServer &worker,int interval_ms)
    : impl_(std::make_unique<Impl>(std::move(coordinator),worker,interval_ms)) {}
WorkerRegistration::~WorkerRegistration()=default;
} // namespace cspark
