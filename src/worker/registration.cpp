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
    WorkerServer &worker;
    struct Signal {
        std::mutex mutex;std::condition_variable wake;bool stopping=false,notified=false;
        void notify() { {std::lock_guard<std::mutex> lock(mutex);notified=true;}wake.notify_one(); }
    };
    std::shared_ptr<Signal> signal=std::make_shared<Signal>();
    std::thread thread;
    Impl(Endpoint address,WorkerServer &server,int ms)
        : coordinator(std::move(address)),endpoint(server.endpoint()),worker_id(server.worker_id()),incarnation(server.incarnation()),interval(ms),worker(server) {
        require(interval>=50 && interval<=60000 && !worker_id.empty(),"invalid heartbeat configuration");
        worker.set_cluster_registration("");
        const std::weak_ptr<Signal> weak=signal;
        worker.set_task_status_callback([weak]{if(auto value=weak.lock())value->notify();});
        thread=std::thread([this] {
            std::string registration;
            auto next_heartbeat=std::chrono::steady_clock::now(),retry_status=next_heartbeat;
            while (true) {
                { std::lock_guard<std::mutex> lock(signal->mutex); if (signal->stopping) break;signal->notified=false; }
                if(std::chrono::steady_clock::now()>=next_heartbeat)try {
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
                    next_heartbeat=std::chrono::steady_clock::now()+std::chrono::milliseconds(interval);
                } catch (const std::exception &) {
                    registration.clear();worker.set_cluster_registration("");
                    next_heartbeat=std::chrono::steady_clock::now()+std::chrono::milliseconds(interval);
                }
                bool pending_retry=false;
                if(!registration.empty()) {
                    const auto updates=worker.task_status_updates(registration);
                    if(!updates.empty()) {
                        if(std::chrono::steady_clock::now()>=retry_status) {
                        try {
                            std::ostringstream body;body<<"task_status_updates "<<std::quoted(worker_id)<<' '<<std::quoted(incarnation)<<' '
                                <<std::quoted(registration)<<' '<<std::quoted(encode_task_status_updates(updates));
                            require(RpcClient(coordinator,1000).service(cluster_request(body.str()))=="accepted","invalid task status acknowledgement");
                            worker.acknowledge_task_status(registration,updates);
                            if(updates.size()==64)signal->notify();
                        }catch(const std::exception &) {
                            // A lost acknowledgement may follow successful delivery.
                            // Retain the same revisions; never replay a Task submit.
                            retry_status=std::chrono::steady_clock::now()+std::chrono::milliseconds(std::min(interval,100));pending_retry=true;
                        }
                        } else pending_retry=true;
                    }
                }
                const auto deadline=pending_retry?std::min(next_heartbeat,retry_status):next_heartbeat;
                std::unique_lock<std::mutex> lock(signal->mutex);
                signal->wake.wait_until(lock,deadline,[this] { return signal->stopping || signal->notified; });
                if(signal->stopping)break;
            }
        });
    }
    ~Impl() {
        worker.set_task_status_callback({});
        {std::lock_guard<std::mutex> lock(signal->mutex);signal->stopping=true;}
        signal->wake.notify_all();if(thread.joinable())thread.join();
    }
};
WorkerRegistration::WorkerRegistration(Endpoint coordinator,WorkerServer &worker,int interval_ms)
    : impl_(std::make_unique<Impl>(std::move(coordinator),worker,interval_ms)) {}
WorkerRegistration::~WorkerRegistration()=default;
} // namespace cspark
