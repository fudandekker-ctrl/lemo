#include "lemo/common/wire_namespace.hpp"
#include "../../src/master/query/result_retention.hpp"

namespace {
struct RetentionGate {
    std::mutex mutex;std::condition_variable changed;
    bool release=false,first_free=false;
    int fail=-1;
    unsigned entered=0,active=0,maximum=0,cancelled=0,renewals=0;
    template<class Predicate> void await(Predicate predicate) {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock,std::chrono::seconds(3),predicate),"retention event gate expired");
    }
};
class RetentionPeer final : public wire::Worker::Service {
public:
    explicit RetentionPeer(RetentionGate &gate):gate_(gate) {
        grpc::ServerBuilder builder;int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(this);server_=builder.BuildAndStart();check(bool(server_),"retention peer start");
        endpoint_={"127.0.0.1",static_cast<uint16_t>(port)};
    }
    ~RetentionPeer(){server_->Shutdown();server_->Wait();}
    Endpoint endpoint() const {return endpoint_;}
    unsigned maximum=0;
    grpc::Status RetainResult(grpc::ServerContext *context,const wire::RetainResultRequest *request,wire::Ack *response) override {
        const auto manifest=protobuf::from_wire(request->result());
        const auto index=manifest.identity.task_id;
        std::unique_lock<std::mutex> lock(gate_.mutex);
        ++gate_.entered;++gate_.active;++active_;
        maximum=std::max(maximum,active_);gate_.maximum=std::max(gate_.maximum,gate_.active);gate_.changed.notify_all();
        const auto finish=[&] {--gate_.active;--active_;gate_.changed.notify_all();};
        // Polling belongs only to this fault endpoint: synchronous gRPC has no
        // cancellation callback. The production waiter must remain event-driven.
        while(!gate_.release && !(gate_.first_free && index==0) && !context->IsCancelled()) {
            if(gate_.fail==int(index) && gate_.entered>=4)break;
            gate_.changed.wait_for(lock,std::chrono::milliseconds(1));
        }
        if(context->IsCancelled()){++gate_.cancelled;finish();return grpc::Status::CANCELLED;}
        if(gate_.fail==int(index)){finish();return {grpc::StatusCode::UNAVAILABLE,"retention fixture owner unavailable"};}
        response->set_state(remote_task_key(manifest.identity)+"-result-"+std::to_string(request->output())+"-held");
        finish();return grpc::Status::OK;
    }
    grpc::Status RenewResult(grpc::ServerContext *,const wire::ResultLeaseRequest *request,wire::Ack *response) override {
        check(!request->key().empty() && request->query_id().empty(),"renewal broadened key scope");
        std::lock_guard<std::mutex> lock(gate_.mutex);++gate_.renewals;gate_.changed.notify_all();
        response->set_state("renewed");return grpc::Status::OK;
    }
private:
    RetentionGate &gate_;unsigned active_=0;Endpoint endpoint_;std::unique_ptr<grpc::Server> server_;
};
void result_retention_contracts(const fs::path &root) {
    using namespace std::chrono_literals;
    using Batch=master_detail::ResultRetentionBatch;
    for(unsigned mode=0;mode<6;++mode) {
        RetentionGate gate;
        if(mode==3)gate.fail=0;
        if(mode==4)gate.first_free=true;
        std::vector<std::unique_ptr<RetentionPeer>> peers;
        for(unsigned i=0;i<4;++i)peers.push_back(std::make_unique<RetentionPeer>(gate));
        const size_t count=mode==4?2:8;
        std::vector<ResultManifest> manifests;std::vector<std::string> owners;
        for(size_t i=0;i<count;++i) {
            manifests.push_back({{"q-retention-events",0,static_cast<uint32_t>(i),0},{{0,root/"part.parquet",1,1}}});
            owners.push_back(peers[mode==4?i:i/2]->endpoint().str());
        }
        Batch batch(std::move(owners),mode==1?1:4,mode==4?40ms:20min);
        CancellationSource stop;std::atomic<unsigned> checks{0};std::vector<size_t> attempted;
        std::future<std::optional<Batch::Failure>> running;
        struct Stop {CancellationSource &stop;~Stop(){stop.cancel();}} release{stop};
        running=std::async(std::launch::async,[&] {
            return batch.run(CancellationContext([&] {++checks;}).with(stop.token()),
                [&](size_t index) {attempted.push_back(index);},
                [&](size_t index,bool renew,const CancellationContext &cancelled,std::function<void()> completed) {
                    auto &peer=*peers[mode==4?index:index/2];const auto &manifest=manifests[index];
                    NetworkClient client(peer.endpoint(),mode==5 && index==0?1000:10000);
                    if(renew)return client.renew_result_async("fixture",remote_task_key(manifest.identity)+"-result-0-held",3600000,cancelled,std::move(completed));
                    return client.retain_result_async("fixture",manifest,0,std::string(64,'a'),3600000,cancelled,std::move(completed));
                });
        });
        gate.await([&] {return gate.entered>=(mode==1?1u:mode==4?2u:4u);});
        if(mode<=1) {
            const auto before=checks.load();
            check(running.wait_for(80ms)==std::future_status::timeout,"retention completed through a closed gate");
            check(checks==before,"retention waiter periodically checked cancellation/readiness");
            {
                std::lock_guard<std::mutex> lock(gate.mutex);
                check(gate.entered==(mode==1?1u:4u),"retention window or owner single-flight changed");
                gate.release=true;gate.changed.notify_all();
            }
        } else if(mode==2)stop.cancel();
        else if(mode==4) {
            gate.await([&] {return gate.renewals>0;});
            check(running.wait_for(0ms)==std::future_status::timeout,"retention skipped a pending owner");
            std::lock_guard<std::mutex> lock(gate.mutex);gate.release=true;gate.changed.notify_all();
        }
        check(running.wait_for(2s)==std::future_status::ready,"retention did not cancel/drain or finish");
        const auto failure=running.get();
        if(mode==2 || mode==3 || mode==5) {
            check(bool(failure) && attempted.size()==4,"failure lost attempted holds or admitted late work");
            bool classified=false;
            try {std::rethrow_exception(failure->error);}
            catch(const Cancelled &){classified=mode==2;}
            catch(const NetworkError &){classified=(mode==3 || mode==5) && failure->index==0;}
            check(classified,"retention failure lost its category or producer");
            gate.await([&] {return gate.active==0;});
        } else {
            check(!failure && attempted.size()==count,"retention omitted a selected result");
            std::lock_guard<std::mutex> lock(gate.mutex);
            check(gate.renewals>=count && gate.entered==count && gate.maximum<=(mode==1?1u:4u),"retention renewal/admission counts differ");
        }
        for(const auto &peer:peers)check(peer->maximum<=1,"same owner retained concurrently");
    }
    {
        Batch batch({"one"},1,20min);CancellationSource stop;unsigned launched=0,attempted=0;stop.cancel();
        auto failure=batch.run(CancellationContext{}.with(stop.token()),[&](size_t){++attempted;},
            [&](size_t,bool,const CancellationContext &,std::function<void()>) {++launched;return std::future<std::string>{};});
        check(failure && !launched && !attempted,"cancel-before-admission dispatched a hold");
    }
    {
        Batch batch({"one"},1,20min);unsigned calls=0;
        auto failure=batch.run({},[](size_t){},[&](size_t,bool,const CancellationContext &,std::function<void()> done) {
            ++calls;std::promise<std::string> reply;auto future=reply.get_future();reply.set_value("ready");done();return future;
        });
        check(!failure && calls==2,"completion-before-wait lost hold or final renewal");
    }
    std::cout<<"PASS result retention events: window 1/4, owner isolation, idle waits, due renewal, failure/cancel/deadline drain and early completion\n";
}
} // namespace
