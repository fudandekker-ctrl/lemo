#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/protocol/cluster_identity.hpp"
#include <condition_variable>
#include <thread>
#include <random>
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include "lemo/common/wire_text.hpp"

namespace lemo {
using namespace cluster_protocol;
struct WorkerRegistration::Impl {
    Endpoint coordinator, endpoint;
    std::string worker_id, incarnation;
    int interval;
    unsigned heartbeat_max_failures=60;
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
        if(const auto raw=lemo::get_environment("LEMO_WORKER_HEARTBEAT_MAX_FAILURES")) {
            const auto value=wire_text::integer(raw,100000);
            require(value>0,"heartbeat failure threshold must be positive");heartbeat_max_failures=static_cast<unsigned>(value);
        }
        worker.set_cluster_registration("");
        const std::weak_ptr<Signal> weak=signal;
        worker.set_task_status_callback([weak](const TaskStatusUpdate &){if(auto value=weak.lock())value->notify();});
        thread=std::thread([this] {
            std::string registration;
            std::mt19937_64 random(std::random_device{}());
            const auto jitter=[&](int low,int high) { return std::chrono::milliseconds(std::uniform_int_distribution<int>(low,high)(random)); };
            unsigned failures=0,status_failures=0,heartbeat_failures=0;int heartbeat_interval=interval,member_lease_ms=0;
            auto reconnect_after=std::chrono::steady_clock::time_point::min();
            auto next_heartbeat=std::chrono::steady_clock::now()+jitter(0,std::min(interval,2000)),retry_status=next_heartbeat;
            std::future<wire::WorkerRegistrationResponse> registering;
            std::future<wire::Ack> reporting, sending_status;
            uint64_t report_revision = 0, registering_sequence = 0;
            std::string report_update, status_registration;
            std::vector<TaskStatusUpdate> status_batch;
            const auto ready=[](auto &future) {
                return future.valid() && future.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
            };
            const auto notify=[value=signal] { value->notify(); };
            while (true) {
                { std::lock_guard<std::mutex> lock(signal->mutex); if (signal->stopping) break;signal->notified=false; }
                if (ready(registering) || ready(reporting)) try {
                    const bool installed=registering.valid();
                    if (installed) {
                        const auto response=registering.get();
                        auto next=response.registration();const auto lease=response.lease_ms();
                        require(!next.empty() && lease>=500 && lease<=3600000,"invalid registration reply");
                        member_lease_ms=static_cast<int>(lease);
                        heartbeat_interval=std::min(interval,std::max(50,static_cast<int>(lease/4)));
                        registration=std::move(next);worker.set_cluster_registration(registration,registering_sequence);
                    } else {
                        const auto response=reporting.get().state();
                        if (response=="reregister") {
                            registration.clear();worker.set_cluster_registration("");failures=0;
                            throw std::runtime_error("master fenced membership; register again");
                        }
                        require(response=="accepted","invalid heartbeat reply");
                        worker.confirm_resource_revision(report_revision,registration,report_update);
                    }
                    failures=0;heartbeat_failures=0;
                    next_heartbeat=std::chrono::steady_clock::now()+(installed ? std::chrono::milliseconds(0) : jitter(std::max(1,heartbeat_interval*4/5),std::max(1,heartbeat_interval*6/5)));
                } catch (const std::exception &) {
                    // As in Spark Executor.reportHeartBeat, only an accepted
                    // heartbeat resets consecutive failures. Retire this execution
                    // generation at the threshold; the daemon itself reconnects.
                    if(!registration.empty() && ++heartbeat_failures>=heartbeat_max_failures) {
                        std::cerr<<"Worker retiring registration after "<<heartbeat_failures<<" heartbeat failures\n";
                        registration.clear();worker.set_cluster_registration("");
                        reconnect_after=std::chrono::steady_clock::now()+std::chrono::milliseconds(member_lease_ms);
                        heartbeat_failures=0;status_batch.clear();
                    }
                    failures=std::min(failures+1,8u);
                    const int ceiling=registration.empty() ? static_cast<int>(std::min<int64_t>(30000,int64_t(std::max(heartbeat_interval,250))<<(failures-1))) : heartbeat_interval;
                    next_heartbeat=std::max(reconnect_after,std::chrono::steady_clock::now()+jitter(std::max(1,ceiling/2),ceiling));
                }
                if (ready(sending_status)) try {
                    require(sending_status.get().state()=="accepted","invalid task status acknowledgement");
                    if (registration==status_registration) worker.acknowledge_task_status(status_registration,status_batch);
                    status_failures=0;
                    if(status_batch.size()==64)signal->notify();
                } catch (const std::exception &) {
                    status_failures=std::min(status_failures+1,6u);
                    const int ceiling=std::min(5000,std::min(interval,100)*(1<<status_failures));
                    retry_status=std::chrono::steady_clock::now()+jitter(std::max(1,ceiling/2),ceiling);
                }
                if (!registering.valid() && !reporting.valid() && std::chrono::steady_clock::now()>=next_heartbeat) try {
                    ClusterClient client(coordinator,1000);
                    if (registration.empty()) {
                        registering_sequence=worker.begin_cluster_registration();
                        wire::WorkerRegistrationRequest request;request.set_worker_id(worker_id);request.set_incarnation(incarnation);
                        request.mutable_endpoint()->set_host(endpoint.host);request.mutable_endpoint()->set_port(endpoint.port);
                        registering=client.call_lifecycle_async<wire::WorkerRegistrationResponse>(std::move(request),
                            [](auto &stub,auto *context,auto *request,auto *response,auto done) {
                                stub.async()->RegisterWorker(context,request,response,std::move(done));
                            },notify);
                    } else {
                        report_revision=worker.resource_revision();report_update=worker.resource_update_id();
                        wire::HeartbeatReportRequest request;request.set_worker_id(worker_id);request.set_incarnation(incarnation);request.set_registration(registration);
                        *request.mutable_inventory()=protobuf::to_wire(worker.inventory_value());
                        reporting=client.call_lifecycle_async<wire::Ack>(std::move(request),
                            [](auto &stub,auto *context,auto *request,auto *response,auto done) {
                                stub.async()->HeartbeatReport(context,request,response,std::move(done));
                            },notify);
                    }
                }
                catch (const std::exception &) {
                    if(!registration.empty() && ++heartbeat_failures>=heartbeat_max_failures) {
                        std::cerr<<"Worker retiring registration after heartbeat submission failures\n";
                        registration.clear();worker.set_cluster_registration("");heartbeat_failures=0;
                        reconnect_after=std::chrono::steady_clock::now()+std::chrono::milliseconds(member_lease_ms);
                    }
                    next_heartbeat=std::max(reconnect_after,std::chrono::steady_clock::now()+jitter(heartbeat_interval,heartbeat_interval*2));
                }
                bool pending_retry=false;
                if (!sending_status.valid() && !registration.empty()) try {
                    auto updates=worker.task_status_updates(registration);
                    if (!updates.empty()) {
                        if (std::chrono::steady_clock::now()>=retry_status) {
                            status_registration=registration;status_batch=std::move(updates);
                            const auto traced = std::find_if(status_batch.begin(),status_batch.end(),[](const auto &update) {
                                return valid_rpc_trace_parent(update.trace_parent);
                            });
                            RpcTraceContext trace_context(traced==status_batch.end() ? std::string{} : traced->trace_parent);
                            std::vector<RpcTaskTraceLink> links;
                            if (lemo_query_trace_enabled()) for (const auto &update:status_batch)
                                links.push_back({update.trace_parent,update.identity.query_id,update.identity.stage_id,update.identity.task_id,update.identity.attempt_id,update.state});
                            RpcTaskTraceLinks trace_links(std::move(links));
                            wire::TaskStatusUpdatesRequest request;request.set_worker_id(worker_id);request.set_incarnation(incarnation);request.set_registration(registration);
                            for(const auto &update:status_batch)*request.add_updates()=protobuf::to_wire(update);
                            sending_status=ClusterClient(coordinator,1000).call_lifecycle_async<wire::Ack>(std::move(request),
                                [](auto &stub,auto *context,auto *request,auto *response,auto done) {
                                    stub.async()->TaskStatusUpdates(context,request,response,std::move(done));
                                },notify);
                        } else pending_retry=true;
                    }
                }
                catch (const std::exception &) {
                    retry_status=std::chrono::steady_clock::now()+std::chrono::milliseconds(std::min(interval,1000));
                    pending_retry=true;
                }
                auto deadline=std::chrono::steady_clock::time_point::max();
                if (!registering.valid() && !reporting.valid()) deadline=next_heartbeat;
                if (pending_retry) deadline=std::min(deadline,retry_status);
                std::unique_lock<std::mutex> lock(signal->mutex);
                signal->wake.wait_until(lock,deadline,[this] { return signal->stopping || signal->notified; });
                if(signal->stopping)break;
            }
            // Callbacks only own Signal; drain before the registration owner exits.
            if (registering.valid()) registering.wait();
            if (reporting.valid()) reporting.wait();
            if (sending_status.valid()) sending_status.wait();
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
} // namespace lemo
