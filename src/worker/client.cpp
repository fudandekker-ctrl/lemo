#include "cspark/common/rpc_trace.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/common/cancellation.hpp"
#include "../transport/grpc_detail.hpp"
#include "../protocol/worker_wire.hpp"
#include "../protocol/result_wire.hpp"

namespace cspark {
using namespace transport_detail;
namespace {
template<class Response, class Request, class Method>
Response call_worker(const Endpoint &endpoint, int timeout, const Request &request, Method method,
    RpcClass kind = RpcClass::Control,const CancellationContext &cancelled = {}) {
    Response response;
    try {unary(endpoint, timeout, [&](auto channel, auto &context) {
        auto stub=wire::Worker::NewStub(channel);
        return ((*stub).*method)(&context,request,&response);
    }, kind,cancelled);}catch(const RpcStatusError &error){
        if(error.status.error_code()==grpc::StatusCode::NOT_FOUND || error.status.error_code()==grpc::StatusCode::FAILED_PRECONDITION)throw NetworkError(error.what());
        throw;
    }
    return response;
}
template<class Request,class Start,class Decode>
std::future<std::string> result_lease_async(const Endpoint &endpoint,int timeout,Request request,
    Start start,Decode decode,RpcClass kind,const CancellationContext &cancelled,std::function<void()> completed) {
    auto reply=std::make_shared<std::promise<std::string>>();auto future=reply->get_future();
    const auto finish=[reply,decode,completed](wire::Ack response,std::exception_ptr error) {
        try {
            if(error)std::rethrow_exception(error);
            reply->set_value(decode(response));
        } catch(const RpcStatusError &error) {
            if(error.status.error_code()==grpc::StatusCode::NOT_FOUND || error.status.error_code()==grpc::StatusCode::FAILED_PRECONDITION)
                reply->set_exception(std::make_exception_ptr(NetworkError(error.what())));
            else reply->set_exception(std::current_exception());
        } catch(...) {reply->set_exception(std::current_exception());}
        if(completed)completed();
    };
    try {invoke_rpc_async<wire::Ack,wire::Worker::Stub>(endpoint,timeout,std::move(request),std::move(start),finish,kind,cancelled);}
    catch(...) {finish({},std::current_exception());}
    return future;
}
template<class Request> Request session_request(const std::string &incarnation) {
    Request request; request.set_incarnation(incarnation); return request;
}
wire::TaskRequest task_request(const std::string &incarnation, const TaskIdentity &identity) {
    auto request=session_request<wire::TaskRequest>(incarnation);
    *request.mutable_identity()=protobuf::to_wire(identity); return request;
}
wire::ResultLeaseRequest lease_request(const std::string &incarnation, const std::string &key,
    const std::string &query, uint32_t lease_ms) {
    auto request=session_request<wire::ResultLeaseRequest>(incarnation);
    request.set_key(key); request.set_query_id(query); request.set_lease_ms(lease_ms); return request;
}

}
NetworkClient::NetworkClient(Endpoint endpoint, int timeout_ms) : RpcClient(std::move(endpoint), timeout_ms) {}
WorkerCapacity NetworkClient::capacity(const std::string &incarnation) {
    auto result=protobuf::from_wire(call_worker<wire::WorkerCapacity>(endpoint_,timeout_ms_,session_request<wire::WorkerSession>(incarnation),&wire::Worker::Stub::Capacity));
    require(result.slots && result.slots<=10000 && result.running<=10000 && result.queued<=10000,"invalid capacity");
    return result;
}
WorkerInventory NetworkClient::inventory(const std::string &incarnation) {
    auto result=protobuf::from_wire(call_worker<wire::WorkerInventory>(endpoint_,timeout_ms_,session_request<wire::WorkerSession>(incarnation),&wire::Worker::Stub::Inventory));
    require(result.slots && result.slots<=10000 && result.threads && result.memory_bytes && result.active_attempts.size()<=4096,"invalid inventory");
    validate_worker_resources(result.resource_config);
    return result;
}
WorkerResourceStatus NetworkClient::resources(const std::string &incarnation) {
    auto result=protobuf::from_wire(call_worker<wire::WorkerResourceStatus>(endpoint_,timeout_ms_,session_request<wire::WorkerSession>(incarnation),&wire::Worker::Stub::Resources));
    validate_worker_resources(result.effective); validate_worker_resources(result.target);
    return result;
}
WorkerResourceStatus NetworkClient::configure_resources(const std::string &incarnation, uint64_t revision,
    const std::string &id, const WorkerResourceConfig &config) {
    validate_worker_resources(config);
    auto request=session_request<wire::ConfigureResourcesRequest>(incarnation);
    request.set_expected_revision(revision); request.set_request_id(id); *request.mutable_config()=protobuf::to_wire(config);
    return protobuf::from_wire(call_worker<wire::WorkerResourceStatus>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::ConfigureResources));
}
void NetworkClient::submit(const std::string &incarnation, const RemoteTask &task) {
    RpcTraceContext trace_context(task.log_context.trace_parent.empty()?current_rpc_trace_parent():task.log_context.trace_parent);
    validate_task_spec(task.spec);
    validate_scan_key_domains(task.scan_keys,task.spec);
    const auto capabilities=inventory(incarnation);
    if(!task.broadcasts.empty() && capabilities.remote_protocol<9)
        throw WorkerCapabilityError("Worker does not support Broadcast objects");
    if(capabilities.remote_protocol<10 && std::any_of(task.broadcasts.begin(),task.broadcasts.end(),[](const auto &object){return !object.empty_blocks.empty();}))
        throw WorkerCapabilityError("Worker does not support empty broadcast proofs");
    if(!task_protocol_compatible(task.spec,capabilities.task_protocol))
        throw WorkerCapabilityError("Worker does not support native fragments");
    auto request=session_request<wire::SubmitTaskRequest>(incarnation);
    if(task.scan_keys.empty() || capabilities.scan_preparation_protocol==1)
        *request.mutable_task()=protobuf::to_wire(task);
    else {
        auto effective=task;effective.scan_keys.clear();
        *request.mutable_task()=protobuf::to_wire(effective);
    }
    require(call_worker<wire::Ack>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::SubmitTask).state()=="accepted","invalid submit acknowledgement");
}
RemoteStatus NetworkClient::status(const std::string &incarnation, const TaskIdentity &id) {
    auto result=protobuf::from_wire(call_worker<wire::RemoteStatus>(endpoint_,timeout_ms_,task_request(incarnation,id),&wire::Worker::Stub::TaskStatus));
    return result;
}
bool NetworkClient::cancel(const std::string &incarnation, const TaskIdentity &id) {
    auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,task_request(incarnation,id),&wire::Worker::Stub::CancelTask, RpcClass::Lifecycle).state();
    require(result=="accepted" || result=="terminal","invalid cancellation acknowledgement"); return result=="accepted";
}
bool NetworkClient::close_query(const std::string &incarnation, const std::string &query) {
    (void)remote_task_key({query,0,0,0});
    auto request=session_request<wire::QueryRequest>(incarnation); request.set_query_id(query);
    auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::CloseQuery, RpcClass::Lifecycle).state();
    require(result=="closed" || result=="draining","invalid close acknowledgement"); return result=="closed";
}

bool NetworkClient::broadcast_lifecycle(const std::string &incarnation, const std::string &query,
    const std::string &id, const std::string &version, bool destroy) {
    auto request=session_request<wire::BroadcastLifecycleRequest>(incarnation);
    request.set_query_id(query);request.set_id(id);request.set_version(version);request.set_destroy(destroy);
    const auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::BroadcastLifecycle);
    require(result.state()=="closed" || result.state()=="draining","invalid broadcast lifecycle response");
    return result.state()=="closed";
}
TaskResultMetadata NetworkClient::fetch_task_result(const std::string &incarnation,const TaskIdentity &identity,
    const CancellationContext &cancelled) {
    const auto response=call_worker<wire::TaskResultMetadata>(endpoint_,timeout_ms_,task_request(incarnation,identity),
        &wire::Worker::Stub::FetchTaskResult,RpcClass::Control,cancelled);
    require(response.ByteSizeLong()<=metadata_limit,"task result metadata exceeds message limit");
    TaskResultMetadata value;value.use_legacy=response.use_legacy();
    if(value.use_legacy) {
        require(!response.has_result() && !response.sha256_size() && !response.observation_sequence(),"invalid legacy result fallback");return value;
    }
    require(response.has_result(),"missing task result metadata");
    value.result=protobuf::from_wire(response.result());value.observation_sequence=response.observation_sequence();
    value.sha256={response.sha256().begin(),response.sha256().end()};
    validate_task_result_metadata(value,identity);return value;
}
std::vector<std::string> NetworkClient::output_hashes(const std::string &incarnation, const ResultManifest &manifest) {
    auto request=session_request<wire::OutputMetadataRequest>(incarnation); *request.mutable_result()=protobuf::to_wire(manifest);
    auto result=call_worker<wire::OutputMetadataResponse>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::OutputMetadata);
    require(static_cast<size_t>(result.sha256_size())==manifest.outputs.size(),"output digest count mismatch");
    for (const auto &hash:result.sha256())require(hash.size()==64 && hash.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid output digest");
    return {result.sha256().begin(),result.sha256().end()};
}
std::shared_ptr<const wire::ResultBatch> NetworkClient::read_result(const std::string &incarnation,
    const std::string &key,const std::string &cursor,uint64_t sequence,const ResultDescriptor &descriptor,const CancellationContext &cancelled) {
    auto request=session_request<wire::ReadResultRequest>(incarnation);
    request.set_key(key);request.set_cursor_id(cursor);request.set_sequence(sequence);
    *request.mutable_descriptor_()=protobuf::to_wire(descriptor);
    auto response=call_worker<wire::FetchBatchResponse>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::ReadResult,RpcClass::Control,cancelled);
    require(response.sequence()==sequence,"remote result response sequence differs");
    if(response.has_error()) {
        require(response.error().sqlstate().size()==5 && response.error().sqlstate().find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")==std::string::npos &&
            response.error().message().size()<=4096 && response.error().message().find('\0')==std::string::npos,"invalid Worker result error");
        throw ResultFetchError(response.error().sqlstate(),response.error().message());
    }
    require(response.has_batch(),"missing remote result batch");
    protobuf::validate_result_batch(response.batch(),descriptor.limits);
    return std::make_shared<const wire::ResultBatch>(std::move(*response.mutable_batch()));
}
void NetworkClient::close_result(const std::string &incarnation,const std::string &key,const std::string &cursor) {
    auto request=session_request<wire::CloseWorkerResultRequest>(incarnation);
    request.set_key(key);request.set_cursor_id(cursor);
    require(call_worker<wire::Ack>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::CloseResult,RpcClass::Lifecycle).state()=="closed",
        "invalid result cursor close reply");
}

std::string NetworkClient::retain_result(const std::string &incarnation, const ResultManifest &manifest,
    uint32_t output, const std::string &sha256, uint32_t lease_ms, const CancellationContext &check_cancelled) {
    auto request=session_request<wire::RetainResultRequest>(incarnation);
    *request.mutable_result()=protobuf::to_wire(manifest); request.set_output(output); request.set_sha256(sha256); request.set_lease_ms(lease_ms);
    auto response=call_worker<wire::Ack>(endpoint_,timeout_ms_,request,&wire::Worker::Stub::RetainResult,RpcClass::Control,check_cancelled);
    auto key=response.state();
    require(valid_key(key),"invalid retained result key"); return key;
}
std::future<std::string> NetworkClient::retain_result_async(const std::string &incarnation,const ResultManifest &manifest,
    uint32_t output,const std::string &sha256,uint32_t lease_ms,const CancellationContext &cancelled,std::function<void()> completed) {
    auto request=session_request<wire::RetainResultRequest>(incarnation);
    *request.mutable_result()=protobuf::to_wire(manifest);request.set_output(output);request.set_sha256(sha256);request.set_lease_ms(lease_ms);
    return result_lease_async(endpoint_,timeout_ms_,std::move(request),
        [](auto &stub,auto *context,auto *request,auto *response,auto done) {stub.async()->RetainResult(context,request,response,std::move(done));},
        [expected=remote_task_key(manifest.identity)+"-result-"+std::to_string(output)+"-held"](const wire::Ack &response) {
            auto key=response.state();require(valid_key(key) && key==expected,"invalid retained result key");return key;},
        RpcClass::Control,cancelled,std::move(completed));
}
std::future<std::string> NetworkClient::renew_result_async(const std::string &incarnation,const std::string &key,
    uint32_t lease_ms,const CancellationContext &cancelled,std::function<void()> completed) {
    return result_lease_async(endpoint_,timeout_ms_,lease_request(incarnation,key,"",lease_ms),
        [](auto &stub,auto *context,auto *request,auto *response,auto done) {stub.async()->RenewResult(context,request,response,std::move(done));},
        [](const wire::Ack &response) {require(response.state()=="renewed","invalid renewal acknowledgement");return response.state();},
        RpcClass::Lifecycle,cancelled,std::move(completed));
}
void NetworkClient::renew_result(const std::string &incarnation, const std::string &key, uint32_t lease_ms) {
    const auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,lease_request(incarnation,key,"",lease_ms),&wire::Worker::Stub::RenewResult, RpcClass::Lifecycle).state();
    require(result=="renewed","invalid renewal acknowledgement");
}
void NetworkClient::renew_results(const std::string &incarnation, const std::string &key, uint32_t lease_ms) {
    const auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,lease_request(incarnation,"",key,lease_ms),&wire::Worker::Stub::RenewResults, RpcClass::Lifecycle).state();
    require(result=="renewed","invalid renewal acknowledgement");
}
bool NetworkClient::release_result(const std::string &incarnation, const std::string &key) {
    const auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,lease_request(incarnation,key,"",0),&wire::Worker::Stub::ReleaseResult, RpcClass::Lifecycle).state();
    require(result=="released" || result=="draining","invalid release acknowledgement"); return result=="released";
}
bool NetworkClient::release_results(const std::string &incarnation, const std::string &key) {
    const auto result=call_worker<wire::Ack>(endpoint_,timeout_ms_,lease_request(incarnation,"",key,0),&wire::Worker::Stub::ReleaseResults, RpcClass::Lifecycle).state();
    require(result=="released" || result=="draining","invalid release acknowledgement"); return result=="released";
}

namespace {
std::exception_ptr worker_error(std::exception_ptr error) {
    if (!error) return {};
    try { std::rethrow_exception(error); }
    catch (const RpcStatusError &e) {
        if (e.status.error_code() == grpc::StatusCode::NOT_FOUND ||
            e.status.error_code() == grpc::StatusCode::FAILED_PRECONDITION)
            return std::make_exception_ptr(NetworkError(e.what()));
    } catch (...) {}
    return error;
}
template<class T> struct WorkerReply {
    std::promise<T> promise;
    std::function<void()> completed;
    void finish(T value, std::exception_ptr error = {}) {
        if (error) promise.set_exception(worker_error(error));
        else promise.set_value(std::move(value));
        try { if (completed) completed(); } catch (...) {}
    }
};
struct SubmitCall : std::enable_shared_from_this<SubmitCall> {
    Endpoint endpoint;
    int timeout;
    wire::SubmitTaskRequest request;
    std::function<std::shared_ptr<void>()> acquire;
    WorkerReply<int> reply;
    unsigned attempts = 0;
    bool submission_unknown = false;
    std::optional<TaskSpec> native_spec;
    std::string trace_parent;
    void fail(std::exception_ptr error, bool sent = false) {
        try { std::rethrow_exception(worker_error(error)); }
        catch (const WorkerBusy &) { reply.finish(submission_unknown ? 2 : 1); }
        catch (const NetworkError &) {
            submission_unknown |= sent;
            if (attempts < 2) start();
            else reply.finish(2);
        } catch (...) { reply.finish(0, std::current_exception()); }
    }
    void start() {
        RpcTraceContext trace_context(trace_parent);
        ++attempts;
        if (native_spec) check_native_capability(request.incarnation(), *native_spec);
        else send();
    }
    void check_native_capability(const std::string &incarnation, TaskSpec spec) {
        try {
            invoke_rpc_async<wire::WorkerInventory, wire::Worker::Stub>(endpoint, timeout,
                session_request<wire::WorkerSession>(incarnation),
                [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                    stub.async()->Inventory(context, request, response, std::move(done));
                }, [self = shared_from_this(), spec = std::move(spec)](wire::WorkerInventory response,
                    std::exception_ptr error) {
                    if (error) { self->fail(error); return; }
                    try {
                        const auto inventory = protobuf::from_wire(response);
                        require(inventory.slots && inventory.slots <= 10000 && inventory.threads &&
                            inventory.memory_bytes && inventory.active_attempts.size() <= 4096, "invalid inventory");
                        validate_worker_resources(inventory.resource_config);
                        if(inventory.scan_preparation_protocol!=1)self->request.mutable_task()->clear_scan_keys();
                        if(self->request.task().broadcasts_size() && inventory.remote_protocol<9)
                            throw WorkerCapabilityError("Worker does not support Broadcast objects");
                        if(inventory.remote_protocol<10 && std::any_of(self->request.task().broadcasts().begin(),self->request.task().broadcasts().end(),
                            [](const auto &object){return object.empty_blocks_size()!=0;}))throw WorkerCapabilityError("Worker does not support empty broadcast proofs");
                        if (!task_protocol_compatible(spec, inventory.task_protocol))
                            throw WorkerCapabilityError("Worker does not support native fragments");
                    } catch (...) { self->reply.finish(0, std::current_exception()); return; }
                    // Inventory uses the same incarnation fence. Admission is released by
                    // invoke_rpc_async before this callback; acquire dispatch only now.
                    self->send();
                });
        } catch (...) { fail(std::current_exception()); }
    }
    void send() {
        RpcTraceContext trace_context(trace_parent);
        std::shared_ptr<void> lease;
        try {
            lease = acquire();
            if (!lease) { reply.finish(submission_unknown ? 2 : 1); return; }
            invoke_rpc_async<wire::Ack, wire::Worker::Stub>(endpoint, timeout, request,
                [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                    stub.async()->SubmitTask(context, request, response, std::move(done));
                }, [self = shared_from_this(), lease](wire::Ack ack, std::exception_ptr error) mutable {
                    lease.reset();
                    if (error) { self->fail(error, true); return; }
                    try { require(ack.state() == "accepted", "invalid submit acknowledgement"); }
                    catch (...) { self->reply.finish(0, std::current_exception()); return; }
                    self->reply.finish(0);
                });
        } catch (const Cancelled &) {
            lease.reset(); reply.finish(submission_unknown ? 2 : 1);
        } catch (...) { lease.reset(); fail(std::current_exception(), true); }
    }
};
void start_status(const Endpoint &endpoint, int timeout, wire::TaskRequest request,
    std::shared_ptr<WorkerReply<RemoteStatus>> reply) {
    try {
        invoke_rpc_async<wire::RemoteStatus, wire::Worker::Stub>(endpoint, timeout, std::move(request),
            [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                stub.async()->TaskStatus(context, request, response, std::move(done));
            }, [reply](wire::RemoteStatus response, std::exception_ptr error) {
                RemoteStatus result;
                if (!error) try {
                    result = protobuf::from_wire(response);
                } catch (...) { error = std::current_exception(); }
                reply->finish(std::move(result), error);
            });
    } catch (...) { reply->finish({}, std::current_exception()); }
}
}
std::future<int> NetworkClient::submit_async(const std::string &incarnation, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed) {
    return start_submit_async(incarnation, task, std::move(acquire), std::move(completed), true);
}
std::future<int> NetworkClient::submit_registered_async(const std::string &incarnation,
    const std::string &registration, uint32_t task_protocol, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed, uint32_t scan_preparation_protocol) {
    require(!incarnation.empty() && valid_key(registration) && task.registration == registration,
        "registered Task session mismatch");
    if (!task_protocol || task_protocol > WorkerInventory{}.task_protocol ||
        !task_protocol_compatible(task.spec, task_protocol))
        throw WorkerCapabilityError("registered Worker does not support Task protocol");
    return start_submit_async(incarnation, task, std::move(acquire), std::move(completed), false, scan_preparation_protocol==1);
}
std::future<int> NetworkClient::start_submit_async(const std::string &incarnation, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed, bool probe, bool scan_preparation) {
    RpcTraceContext trace_context(task.log_context.trace_parent.empty()?current_rpc_trace_parent():task.log_context.trace_parent);
    validate_task_spec(task.spec);
    auto call = std::make_shared<SubmitCall>();
    call->trace_parent=current_rpc_trace_parent();
    call->endpoint = endpoint_; call->timeout = timeout_ms_; call->acquire = std::move(acquire);
    call->request = session_request<wire::SubmitTaskRequest>(incarnation);
    *call->request.mutable_task() = protobuf::to_wire(task);
    if(!scan_preparation)call->request.mutable_task()->clear_scan_keys();
    call->reply.completed = std::move(completed);
    auto result = call->reply.promise.get_future();
    if (probe && task_native_fragment(task.spec)) call->native_spec = task.spec;
    call->start();
    return result;
}
std::future<RemoteStatus> NetworkClient::status_async(const std::string &incarnation,
    const TaskIdentity &id, std::function<void()> completed) {
    auto reply = std::make_shared<WorkerReply<RemoteStatus>>(); reply->completed = std::move(completed);
    auto result = reply->promise.get_future();
    start_status(endpoint_, timeout_ms_, task_request(incarnation, id), reply); return result;
}
std::future<RemoteStatus> NetworkClient::retire_async(const std::string &incarnation,
    const TaskIdentity &id, bool fetch_status, std::function<void()> completed) {
    auto reply = std::make_shared<WorkerReply<RemoteStatus>>(); reply->completed = std::move(completed);
    auto result = reply->promise.get_future();
    auto request = task_request(incarnation, id);
    try {
        invoke_rpc_async<wire::Ack, wire::Worker::Stub>(endpoint_, timeout_ms_, request,
            [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                stub.async()->CancelTask(context, request, response, std::move(done));
            }, [reply, request, endpoint = endpoint_, timeout = timeout_ms_, fetch_status](wire::Ack ack, std::exception_ptr error) {
                if (!error) try { require(ack.state() == "accepted" || ack.state() == "terminal", "invalid cancellation acknowledgement"); }
                catch (...) { error = std::current_exception(); }
                if (error) reply->finish({}, error);
                else if (fetch_status) start_status(endpoint, timeout, request, reply);
                else reply->finish(RemoteStatus{"queued", 0, {}, {}, {}});
            }, RpcClass::Lifecycle);
    } catch (...) { reply->finish({}, std::current_exception()); }
    return result;
}
} // namespace cspark
