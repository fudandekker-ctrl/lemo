#include "cspark/protocol/cluster.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/worker/registration.hpp"
#include "../protocol/cluster_detail.hpp"
#include <condition_variable>
#include <thread>
#include <random>
#include <algorithm>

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
            std::mt19937_64 random(std::random_device{}());
            const auto jitter=[&](int low,int high) { return std::chrono::milliseconds(std::uniform_int_distribution<int>(low,high)(random)); };
            unsigned failures=0,status_failures=0;int heartbeat_interval=interval;
            auto next_heartbeat=std::chrono::steady_clock::now()+jitter(0,std::min(interval,2000)),retry_status=next_heartbeat;
            while (true) {
                { std::lock_guard<std::mutex> lock(signal->mutex); if (signal->stopping) break;signal->notified=false; }
                if(std::chrono::steady_clock::now()>=next_heartbeat)try {
                    const auto resource_revision=worker.resource_revision();
                    const auto update_id=worker.resource_update_id();
                    std::ostringstream body;bool report_confirmed=false;
                    if (registration.empty()) {
                        body << "register_with_lease " << std::quoted(worker_id) << ' ' << std::quoted(incarnation) << ' ' << std::quoted(endpoint.str());
                        std::istringstream response(RpcClient(coordinator,1000).service(cluster_request(body.str())));
                        std::string next;int lease=0;
                        response >> std::quoted(next) >> lease;
                        require(bool(response) && !next.empty() && lease>=500 && lease<=3600000,"invalid registration reply");
                        response>>std::ws;require(response.eof(),"trailing registration reply");
                        heartbeat_interval=std::min(interval,std::max(50,lease/4));
                        registration=std::move(next);worker.set_cluster_registration(registration);
                    } else {
                        body << "heartbeat_report " << std::quoted(worker_id) << ' ' << std::quoted(incarnation) << ' ' << std::quoted(registration)
                             << ' ' << std::quoted(worker.inventory());
                        const auto response=RpcClient(coordinator,1000).service(cluster_request(body.str()));
                        if (response=="reregister") {
                            registration.clear();worker.set_cluster_registration("");failures=0;
                            throw std::runtime_error("master fenced membership; register again");
                        }
                        require(response=="accepted","invalid heartbeat reply");report_confirmed=true;
                    }
                    // A duplicate register reply can refer to an earlier
                    // inventory. Only the acknowledged report proves that the
                    // current resources/update fence reached this master.
                    if (report_confirmed) worker.confirm_resource_revision(resource_revision,registration,update_id);
                    failures=0;
                    next_heartbeat=std::chrono::steady_clock::now()+jitter(std::max(1,heartbeat_interval*4/5),std::max(1,heartbeat_interval*6/5));
                } catch (const std::exception &) {
                    // A missing ACK is not a revoked registration. Keep its
                    // identity and pending notices until an explicit fence.
                    failures=std::min(failures+1,8u);
                    const int ceiling=static_cast<int>(std::min<int64_t>(30000,int64_t(std::max(heartbeat_interval,250))<<(failures-1)));
                    next_heartbeat=std::chrono::steady_clock::now()+jitter(std::max(1,ceiling/2),ceiling);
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
                            worker.acknowledge_task_status(registration,updates);status_failures=0;
                            if(updates.size()==64)signal->notify();
                        }catch(const std::exception &) {
                            // A lost acknowledgement may follow successful delivery.
                            // Retain the same revisions; never replay a Task submit.
                            status_failures=std::min(status_failures+1,6u);
                            const int ceiling=std::min(5000,std::min(interval,100)*(1<<status_failures));
                            retry_status=std::chrono::steady_clock::now()+jitter(std::max(1,ceiling/2),ceiling);pending_retry=true;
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
