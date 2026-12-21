#include "lemo/common/wire_namespace.hpp"
// Exercise the production submit client through real gRPC. First replies are
// lost deliberately; the fixed Task envelope, not mutable fixture state, is oracle.
struct MoveSubmitPeer final:wire::Worker::Service {
    Endpoint endpoint;std::unique_ptr<grpc::Server> server;
    std::mutex mutex;std::map<std::string,std::vector<std::string>> envelopes;
    std::atomic<unsigned> full{0},references{0},ordinary{0},inventories{0};
    bool valid=true,legacy_probe=false;
    MoveSubmitPeer() {
        grpc::ServerBuilder builder;int port=0;builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(this);server=builder.BuildAndStart();check(bool(server),"move submit peer startup");
        endpoint={"127.0.0.1",static_cast<uint16_t>(port)};
    }
    ~MoveSubmitPeer(){server->Shutdown();server->Wait();}
    bool remember(const std::string &key,const std::string &bytes,bool correct) {
        std::lock_guard<std::mutex> guard(mutex);auto &values=envelopes[key];
        valid=valid && correct && (values.empty() || values.front()==bytes);values.push_back(bytes);return values.size()==1;
    }
    grpc::Status Inventory(grpc::ServerContext *,const wire::WorkerSession *request,wire::WorkerInventory *reply) override {
        ++inventories;WorkerInventory value;value.slots=value.resource_config.slots;value.threads=value.resource_config.threads;
        value.memory_bytes=value.resource_config.memory_bytes;
        // Even if a later probe reports support, the already stripped request
        // must not gain fields when it is rebuilt after an unknown submission.
        value.scan_preparation_protocol=inventories==1?0:1;
        {std::lock_guard<std::mutex> guard(mutex);valid=valid && request->incarnation()=="incarnation";}
        *reply=protobuf::to_wire(value);return grpc::Status::OK;
    }
    grpc::Status SubmitDefinitionTask(grpc::ServerContext *,const wire::DefinitionTaskRequest *request,wire::DefinitionTaskResponse *reply) override {
        if(request->has_definition())++full;else ++references;
        const auto task=protobuf::from_wire(request->binding().spec().identity());
        const bool first=remember(remote_task_key(task),request->SerializeAsString(),request->incarnation()=="incarnation" &&
            request->binding().registration()=="registration" && !request->metadata_id().empty() &&
            request->has_metadata()==request->has_definition());
        if(first)return {grpc::StatusCode::UNAVAILABLE,"injected lost submit reply"};
        reply->set_definition_id(request->definition_id());reply->set_metadata_id(request->metadata_id());
        reply->set_resident(true);reply->set_metadata_resident(true);return grpc::Status::OK;
    }
    grpc::Status SubmitTask(grpc::ServerContext *,const wire::SubmitTaskRequest *request,wire::Ack *reply) override {
        ++ordinary;const auto task=protobuf::from_wire(request->task());
        const bool first=remember(remote_task_key(task.spec.identity),request->SerializeAsString(),
            request->incarnation()=="incarnation" && task.registration=="registration" &&
            (!legacy_probe || request->task().scan_keys().empty()));
        if(first)return {grpc::StatusCode::UNAVAILABLE,"injected lost complete reply"};
        reply->set_state("accepted");return grpc::Status::OK;
    }
};
void submission_move_cases() {
    auto task=broadcast_task_value();task.broadcast_description=make_shared_broadcast_description(task);
    std::atomic<unsigned> held{0},completed{0};
    struct Credit {std::atomic<unsigned> &held;explicit Credit(std::atomic<unsigned> &value):held(value){++held;}~Credit(){--held;}};
    const auto acquire=[&]()->std::shared_ptr<void>{return std::make_shared<Credit>(held);};
    const auto done=[&]{check(held==0,"submit completion preceded dispatch credit release");++completed;};
    {MoveSubmitPeer peer;auto sender=backend(peer.endpoint, true);
        for(unsigned i=0;i<2;++i) {
            task.spec.identity.task_id=i;
            auto result=sender->submit_async(0,task,acquire,done);
            check(result.get()==0,"moved full/reference request failed successful retry");
            await([&]{return completed==i+1;});
        }
        check(peer.full==2 && peer.references==2 && peer.valid && peer.envelopes.size()==2,
            "retry changed full/reference envelope, scope or wire contents");
    }
    task.spec.identity.task_id=3;
    {MoveSubmitPeer peer;auto sender=backend(peer.endpoint, false);
        check(sender->submit_async(0,task,acquire,done).get()==0,
            "moved complete request failed successful retry");
        await([&]{return completed==3;});
        check(peer.ordinary==2 && peer.valid,"complete retry lost incarnation or changed contents");
    }
    {MoveSubmitPeer peer;peer.legacy_probe=true;NetworkClient client(peer.endpoint,1000);
        ScanKeyDomain domain;domain.target_port=task.broadcasts[0].port;domain.schema=task.broadcasts[0].schema;
        const auto &block=task.broadcasts[0].blocks[0];
        domain.blocks={{block.producer,block.incarnation,block.port,block.partition,task.files[0],task.input_sha256.at(0),false}};
        task.scan_keys={domain};
        check(client.submit_async("incarnation",task,acquire,done).get()==0,"moved legacy probe retry failed");
        await([&]{return completed==4;});
        check(peer.ordinary==2 && peer.inventories==2 && peer.valid,"retry restored fields stripped for old Worker");
    }
    await([&]{return completed==4;});
    check(completed==4 && held==0,"moved request changed completion count or retained dispatch credit");
}
