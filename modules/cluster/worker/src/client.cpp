#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include <iostream>
#include <algorithm>
#include "lemo/worker/client.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "archive_retry.hpp"
#include "client_rpc.hpp"
#include "lemo/common/fingerprint.hpp"
#include <mutex>
#include <map>

namespace lemo {
using namespace transport_detail;
using worker_detail::WorkerClientRpc;
// Per-query Backend-owned advisory indexes. Closures retain this owner only
// until admitted calls drain; it never owns Registry/Task state or worker slots.
struct TaskDefinitionState {
    static constexpr size_t descriptor_limit = 256;
    static constexpr uint64_t descriptor_bytes_limit = 32ULL << 20;
    struct Descriptor {
        std::shared_ptr<const TaskComputationBase> base;
        wire::NativeTaskFragment wire;
        std::string id;
        uint64_t charge = 0;
        uint64_t last_use = 0;
    };
    static constexpr int cancelled = -2, expired = -1;
    struct Waiter {std::string identity;std::chrono::steady_clock::time_point expires;std::function<void(int)> callback;};
    struct Entry {enum Phase {Loading,Ready,Bypass};Phase phase=Loading;uint32_t stage=0;std::vector<Waiter> waiters;};
    std::mutex mutex;std::string owner;
    std::map<const TaskComputationBase *,std::shared_ptr<Descriptor>> descriptors;
    std::map<std::string,Entry> entries;uint64_t bytes=0;
    uint64_t descriptor_access = 0;
    std::multimap<std::string,std::pair<std::string,std::chrono::steady_clock::time_point>> pending;
    void remove_pending(const std::string &key,const Waiter &waiter) {
        const auto range=pending.equal_range(waiter.identity);
        for(auto it=range.first;it!=range.second;++it)if(it->second.first==key && it->second.second==waiter.expires){pending.erase(it);return;}
    }
    std::shared_ptr<Descriptor> describe(std::shared_ptr<const TaskComputationBase> base, const char *&bypass_reason) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = descriptors.find(base.get());
            if (found != descriptors.end()) {
                found->second->last_use = ++descriptor_access;
                return found->second;
            }
        }
        auto value = std::make_shared<Descriptor>();
        value->base = std::move(base);
        value->wire = protobuf::definition_to_wire(*value->base);
        value->id = protobuf::definition_id(value->wire);
        value->charge = value->wire.ByteSizeLong() * 128 + 65536;
        if (value->charge > descriptor_bytes_limit) {
            bypass_reason = "descriptor_too_large";
            return {};
        }

        std::lock_guard<std::mutex> lock(mutex);
        const auto found = descriptors.find(value->base.get());
        if (found != descriptors.end()) {
            found->second->last_use = ++descriptor_access;
            return found->second;
        }
        while (descriptors.size() >= descriptor_limit || bytes > descriptor_bytes_limit - value->charge) {
            auto oldest = descriptors.end();
            for (auto candidate = descriptors.begin(); candidate != descriptors.end(); ++candidate) {
                // Pending and in-flight SubmitCalls keep their descriptor charged.
                if (candidate->second.use_count() == 1 &&
                    (oldest == descriptors.end() || candidate->second->last_use < oldest->second->last_use))
                    oldest = candidate;
            }
            if (oldest == descriptors.end()) {
                bypass_reason = descriptors.size() >= descriptor_limit ?
                    "descriptor_count_limit" : "descriptor_bytes_limit";
                return {};
            }
            bytes -= oldest->second->charge;
            descriptors.erase(oldest);
        }
        value->last_use = ++descriptor_access;
        descriptors.emplace(value->base.get(), value);
        bytes += value->charge;
        return value;
    }
    void complete(const std::string &key,bool resident) {
        std::vector<Waiter> callbacks;
        {std::lock_guard<std::mutex> lock(mutex);auto it=entries.find(key);if(it==entries.end())return;
            it->second.phase=resident?Entry::Ready:Entry::Bypass;
            for(const auto &waiter:it->second.waiters)remove_pending(key,waiter);
            callbacks.swap(it->second.waiters);}
        for(auto &waiter:callbacks)waiter.callback(resident);
    }
};
void NetworkClient::cancel_definition_waiters(const std::shared_ptr<TaskDefinitionState> &state,const std::set<uint32_t> &stages) {
    if(!state)return;
    std::vector<std::function<void(int)>> callbacks;
    {std::lock_guard<std::mutex> lock(state->mutex);
        for(auto &item:state->entries)if(stages.empty() || stages.count(item.second.stage)) {
            item.second.phase=TaskDefinitionState::Entry::Bypass;
            for(auto &waiter:item.second.waiters){state->remove_pending(item.first,waiter);callbacks.push_back(std::move(waiter.callback));}
            item.second.waiters.clear();
        }
    }
    for(auto &callback:callbacks)callback(TaskDefinitionState::cancelled);
}
std::optional<std::chrono::steady_clock::time_point> NetworkClient::definition_wait_deadline(
    const std::shared_ptr<TaskDefinitionState> &state,const TaskIdentity &identity) {
    if(!state)return {};
    const auto key=remote_task_key(identity);std::lock_guard<std::mutex> lock(state->mutex);
    const auto range=state->pending.equal_range(key);std::optional<std::chrono::steady_clock::time_point> deadline;
    for(auto it=range.first;it!=range.second;++it)if(!deadline || it->second.second<*deadline)deadline=it->second.second;
    return deadline;
}
void NetworkClient::expire_definition_waiter(const std::shared_ptr<TaskDefinitionState> &state,const TaskIdentity &identity) {
    if(!state)return;
    const auto key=remote_task_key(identity);const auto now=std::chrono::steady_clock::now();
    std::vector<std::function<void(int)>> callbacks;
    {std::lock_guard<std::mutex> lock(state->mutex);const auto range=state->pending.equal_range(key);
        for(auto it=range.first;it!=range.second;) {
            if(it->second.second>now){++it;continue;}
            auto entry=state->entries.find(it->second.first);
            if(entry!=state->entries.end()) {
                auto &waiters=entry->second.waiters;
                for(auto w=waiters.begin();w!=waiters.end();)if(w->identity==key && w->expires<=now) {
                    callbacks.push_back(std::move(w->callback));w=waiters.erase(w);
                }else ++w;
            }
            it=state->pending.erase(it);
        }
    }
    for(auto &callback:callbacks)callback(TaskDefinitionState::expired);
}
std::shared_ptr<TaskDefinitionState> NetworkClient::definition_state() {
    auto state=std::make_shared<TaskDefinitionState>();state->owner=token();return state;
}
namespace {
template<class Response, class Request, class Method>
Response call_worker(const Endpoint &endpoint, int timeout, const Request &request, Method method,
    RpcClass kind = RpcClass::Control,const CancellationContext &cancelled = {}) {
    try {return WorkerClientRpc::call<Response,wire::Worker::Stub>(endpoint,timeout,request,method,kind,cancelled);}
    catch (const RpcStatusError &error) {
        if(error.status.error_code()==grpc::StatusCode::NOT_FOUND || error.status.error_code()==grpc::StatusCode::FAILED_PRECONDITION)throw NetworkError(error.what());
        throw;
    }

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
    try {WorkerClientRpc::async<wire::Ack,wire::Worker::Stub>(endpoint,timeout,std::move(request),std::move(start),finish,kind,cancelled);}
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
ShuffleOutputState NetworkClient::check_shuffle_output(const ShuffleBlockIdentity &block, const CancellationContext &cancelled) {
    const auto response = WorkerClientRpc::call<wire::ShuffleOutputStatus,wire::Cluster::Stub>(
        endpoint_,timeout_ms_,protobuf::to_wire(block),&wire::Cluster::Stub::CheckShuffleOutput,
        transport_detail::RpcClass::Control,cancelled);
    if (response.state() > 2) throw NetworkError("invalid Shuffle output status");
    return static_cast<ShuffleOutputState>(response.state());
}
ShuffleMetadataPage NetworkClient::shuffle_metadata(const ShuffleMetadataRequest &request,
    const std::function<void()> &check_cancelled) {
    if (check_cancelled) check_cancelled();
    if (!request.count || request.count > 128 || request.read.map_begin >= request.read.map_end ||
        request.read.bucket_begin >= request.read.bucket_end) throw std::invalid_argument("invalid Shuffle metadata request");
    wire::ShuffleMetadataRequest call;
    call.set_query(request.query); *call.mutable_read() = protobuf::to_wire(request.read);
    call.set_offset(request.offset); call.set_count(request.count);
    auto reply=WorkerClientRpc::call<wire::ShuffleMetadataPage,wire::Cluster::Stub>(
        endpoint_,timeout_ms_,call,&wire::Cluster::Stub::ShuffleMetadata);
    if (check_cancelled) check_cancelled();
    const auto maps = uint64_t(request.read.map_end-request.read.map_begin);
    const auto total = maps*(request.read.bucket_end-request.read.bucket_begin);
    if (request.offset > total || reply.snapshot() != request.read.snapshot || reply.offset() != request.offset ||
        reply.total() != total || uint64_t(reply.blocks_size()) != std::min<uint64_t>(request.count,total-request.offset))
        throw NetworkError("incomplete or foreign Shuffle metadata page");
    ShuffleMetadataPage result{reply.snapshot(),reply.offset(),reply.total(),{}};
    for (const auto &item : reply.blocks()) {
        auto block = protobuf::from_wire(item);
        const auto ordinal = request.offset+result.blocks.size();
        if (block.identity.snapshot != request.read.snapshot || block.identity.producer.query_id != request.query ||
            block.identity.producer.stage_id != request.read.stage || block.identity.port != request.read.port ||
            block.identity.bucket != request.read.bucket_begin+ordinal/maps || block.identity.incarnation.empty() ||
            block.sha256.size() != 64 || block.sha256.find_first_not_of("0123456789abcdef") != std::string::npos ||
            (!block.empty && (block.file.origin != InputOrigin::ExchangeOutput || !block.file.owner.port || block.file.key.empty())))
            throw NetworkError("invalid selected Shuffle block metadata");
        result.blocks.push_back(std::move(block));
    }
    return result;
}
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
    if (capabilities.remote_protocol < 14 && std::any_of(task.files.begin(), task.files.end(),
        [](const auto &file) { return file.format == ShuffleFormat::DuckDB; }))
        throw WorkerCapabilityError("Worker lacks native Shuffle format support");
    if (capabilities.remote_protocol<13 && std::any_of(task.files.begin(),task.files.end(),
        [](const auto &file) { return !file.parquet_parts.empty(); }))
        throw WorkerCapabilityError("Worker lacks multipart Shuffle protocol");
    if(!task.shuffle_reads.empty() && capabilities.remote_protocol<12)
        throw WorkerCapabilityError("Worker lacks shared Shuffle dependency protocol");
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
std::future<std::string> NetworkClient::close_query_async(const std::string &incarnation,const std::string &query,
    const CancellationContext &cancelled,std::function<void()> completed) {
    (void)remote_task_key({query,0,0,0});
    auto request=session_request<wire::QueryRequest>(incarnation);request.set_query_id(query);
    return result_lease_async(endpoint_,timeout_ms_,std::move(request),
        [](auto &stub,auto *context,auto *request,auto *response,auto done) {stub.async()->CloseQuery(context,request,response,std::move(done));},
        [](const wire::Ack &response) {
            require(response.state()=="closed" || response.state()=="draining","invalid close acknowledgement");
            return response.state();
        },RpcClass::Lifecycle,cancelled,std::move(completed));
}

CacheControlReply NetworkClient::control_cache(const std::string &incarnation,
        const CacheControlRequest &value, const CancellationContext &cancelled) {
    auto request = session_request<wire::CacheControlRequest>(incarnation);
    switch (value.action) {
    case CacheControlAction::Register: request.set_action(wire::CacheControlRequest::REGISTER); break;
    case CacheControlAction::Publish: request.set_action(wire::CacheControlRequest::PUBLISH); break;
    case CacheControlAction::Invalidate: request.set_action(wire::CacheControlRequest::INVALIDATE); break;
    case CacheControlAction::Release: request.set_action(wire::CacheControlRequest::RELEASE); break;
    }
    request.set_registration(value.registration);
    request.set_cache_id(value.cache_id);
    request.set_registration_epoch(value.registration_epoch);
    request.set_terminal_rejection(true);
    request.set_partition_version(value.partition_version);
    request.set_partition(value.partition);
    request.set_partition_count(value.partition_count);
    request.set_bytes(value.bytes);
    if (!value.attempt.query_id.empty()) *request.mutable_attempt() = protobuf::to_wire(value.attempt);
    request.set_output_port(value.output_port);
    request.set_output_partition(value.output_partition);
    request.set_sha256(value.sha256);
    try {
        const auto reply = call_worker<wire::CacheControlReply>(endpoint_,timeout_ms_,request,
            &wire::Worker::Stub::ControlCache,
            value.action == CacheControlAction::Publish ? RpcClass::Control : RpcClass::Lifecycle,cancelled);
        require(reply.state()=="registered" || reply.state()=="published" || reply.state()=="missing" ||
            reply.state()=="closed" || reply.state()=="draining" ||
            (value.action==CacheControlAction::Register && reply.state()=="rejected"), "invalid cache control reply");
        require((reply.state()=="published") == !reply.artifact_key().empty(), "invalid cache artifact reply");
        require((reply.state()=="registered") == bool(reply.registration_epoch()), "invalid cache registration epoch");
        return {reply.state(),reply.artifact_key(),reply.registration_epoch()};
    } catch (const RpcStatusError &error) {
        if (error.status.error_code()==grpc::StatusCode::UNIMPLEMENTED) return {"unsupported",{}};
        throw;
    }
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
std::unique_ptr<wire::ResultBatch> NetworkClient::read_result(const std::string &incarnation,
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
    return std::make_unique<wire::ResultBatch>(std::move(*response.mutable_batch()));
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
std::shared_ptr<const wire::ArchivedResultRecord> NetworkClient::archive_result(const std::string &incarnation,
    const std::string &key,uint64_t expires_at_ms,bool discard,const CancellationContext &cancelled) {
    auto request=session_request<wire::ArchiveResultRequest>(incarnation);
    request.set_key(key);request.set_expires_at_ms(expires_at_ms);request.set_discard(discard);
    const auto until=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms_);
    static worker_detail::ArchiveRetryRegistry retries;
    auto lease=retries.acquire(endpoint_,incarnation);
    for(unsigned attempt=0;attempt<worker_detail::ArchiveRetryRegistry::attempts;++attempt) {
        auto turn=lease.enter(until,cancelled);
        const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(until-std::chrono::steady_clock::now()).count();
        if(remaining<=0)throw WorkerBusy("result archive admission deadline expired");
        try {
            // Local admission waits for a real permit release. Only an actual
            // remote RESOURCE_EXHAUSTED response reaches the Busy retry branch.
            auto reply=WorkerClientRpc::call<wire::ArchiveResultReply,wire::Worker::Stub>(
                endpoint_,static_cast<int>(remaining),request,&wire::Worker::Stub::ArchiveResult,
                RpcClass::Control,cancelled,true);
            turn.success();return std::make_shared<const wire::ArchivedResultRecord>(reply.record());
        } catch(const WorkerBusy &) {
            turn.busy();if(attempt+1==worker_detail::ArchiveRetryRegistry::attempts)throw;
        }
    }
    throw WorkerBusy("result archive retry budget exhausted");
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
    std::string incarnation;
    bool scan_preparation=true;
    wire::SubmitTaskRequest request;
    std::function<std::shared_ptr<void>()> acquire;
    WorkerReply<int> reply;
    unsigned attempts = 0;
    std::shared_ptr<TaskDefinitionState> definitions;
    std::shared_ptr<TaskDefinitionState::Descriptor> definition;
    std::shared_ptr<const RemoteTask> original;
    wire::DefinitionTaskRequest definition_request;
    std::string definition_key;
    bool definition_leader=false,use_definition=false,reference=false,metadata_enabled=false;
    std::optional<wire::BroadcastInputMetadata> metadata;
    const wire::BroadcastInputMetadata *shared_metadata = nullptr;
    wire::RemoteTask metadata_binding;
    std::string metadata_id;
    std::chrono::steady_clock::time_point expires;
    void announce(bool resident) {
        if(definition_leader){definition_leader=false;definitions->complete(definition_key,resident);}
    }
    void finish(int value,std::exception_ptr error={}) {announce(false);reply.finish(value,error);}
    // Use the submission's trace even when a waiter resumes on another thread.
    // The last cause never resolves an earlier send with an unknown result.
    void finish_admission(const char *reason, int outcome) {
        if (!trace_parent.empty()) capture_log([&] {
            auto context = task_log_context(original->spec.identity, original->log_context);
            context.worker = endpoint.str();
            context.incarnation = incarnation;
            context.registration = original->registration;
            LogRecord event("master", "task_submission", "DEBUG", "task_submission_admission");
            event.context(context).field("trace_parent", trace_parent)
                .field("reason", reason).field("outcome", outcome == 1 ? "not_admitted" : "unknown");
            emit_log(std::clog, std::move(event));
        });
        finish(outcome);
    }
    void ordinary_request(const char *reason = nullptr) {
        request=session_request<wire::SubmitTaskRequest>(incarnation);
        *request.mutable_task()=protobuf::to_wire(*original);
        if(!scan_preparation)request.mutable_task()->clear_scan_keys();
        use_definition=false;
        if (reason && lemo_query_trace_enabled()) capture_log([&] {
            LogRecord event("master", "task_submission", "DEBUG", "task_definition_bypass");
            event.context(task_log_context(original->spec.identity, original->log_context))
                .field("reason", reason)
                .field("request_bytes", request.ByteSizeLong());
            emit_log(std::clog, std::move(event));
        });
    }
    void begin_definition() {
        try {
            if (!definitions || !original->spec.computation_base) {
                ordinary_request(definitions ? "no_computation_base" : "definition_protocol_unavailable");
                start();
                return;
            }
            const char *bypass_reason = nullptr;
            definition = definitions->describe(original->spec.computation_base, bypass_reason);
            if (!definition) {
                ordinary_request(bypass_reason);
                start();
                return;
            }
            if(metadata_enabled && original->broadcast_metadata_eligible) {
                if(original->broadcast_description) {
                    metadata_binding=protobuf::shared_broadcast_binding_to_wire(*original);
                    shared_metadata=&protobuf::shared_broadcast_metadata(*original->broadcast_description);
                    metadata_id=protobuf::shared_broadcast_metadata_id(*original->broadcast_description);
                } else {
                    metadata_binding=protobuf::definition_binding_to_wire(*original);
                    metadata=protobuf::take_broadcast_metadata(metadata_binding);
                    if(metadata)metadata_id=protobuf::broadcast_metadata_id(*metadata);
                }
            }
            definition_key=endpoint.str()+"|"+incarnation+"|"+original->registration+"|"+
                original->spec.identity.query_id+"|"+std::to_string(original->spec.identity.stage_id)+"|"+definition->id+"|"+metadata_id;
            bool wait=false,ready=false,bypass=false;
            {std::lock_guard<std::mutex> lock(definitions->mutex);auto it=definitions->entries.find(definition_key);
                if(it==definitions->entries.end()) {
                    if(definitions->entries.size()>=1024)bypass=true;
                    else {auto entry=TaskDefinitionState::Entry{};entry.stage=original->spec.identity.stage_id;definitions->entries.emplace(definition_key,std::move(entry));definition_leader=true;}
                } else if(it->second.phase==TaskDefinitionState::Entry::Loading) {
                    // All waiters already own the original bounded send charge.
                    if(definitions->pending.size()>=1024)bypass=true;
                    else {
                    const auto identity=remote_task_key(original->spec.identity);
                    auto pending=definitions->pending.emplace(identity,std::make_pair(definition_key,expires));
                    try {
                        it->second.waiters.push_back({identity,expires,[self=shared_from_this()](int resident) {
                            if (resident < 0) self->finish_admission(resident == TaskDefinitionState::expired
                                ? "definition_deadline" : "definition_cancelled", 1);
                            else self->resume_definition(resident);
                        }});
                    }
                    catch(...){definitions->pending.erase(pending);throw;}
                    wait=true;
                    }
                } else {ready=it->second.phase==TaskDefinitionState::Entry::Ready;bypass=!ready;}
            }
            if(wait)return;
            if(bypass){ordinary_request("cache_bypass");start();}else resume_definition(ready);
        }catch(...){finish(0,std::current_exception());}
    }
    void rebuild_definition_request() {
        definition_request.Clear();
        definition_request.set_incarnation(incarnation);definition_request.set_owner(definitions->owner);
        definition_request.set_definition_id(definition->id);
        if(metadata || shared_metadata) {
            *definition_request.mutable_binding()=metadata_binding;
            definition_request.set_metadata_id(metadata_id);
            if(!reference)*definition_request.mutable_metadata()=shared_metadata?*shared_metadata:*metadata;
        }else *definition_request.mutable_binding()=protobuf::definition_binding_to_wire(*original);
        if(!reference)*definition_request.mutable_definition()=definition->wire;
    }
    void resume_definition(bool resident) {
        try {
            if(!resident && !definition_leader){ordinary_request("definition_not_resident");start();return;}
            use_definition=true;reference=resident;
            rebuild_definition_request();
            if(definition_request.ByteSizeLong()>metadata_limit) {
                // The extra owner/reference envelope must not narrow the old
                // complete request's legal message domain.
                announce(false);ordinary_request("definition_request_too_large");
            }
            start();
        }catch(...){finish(0,std::current_exception());}
    }
    bool submission_unknown = false;
    std::optional<TaskSpec> native_spec;
    std::string trace_parent;
    void fail(std::exception_ptr error, bool sent, const char *busy_reason) {
        try { std::rethrow_exception(worker_error(error)); }
        catch (const WorkerBusy &) { finish_admission(busy_reason, submission_unknown ? 2 : 1); }
        catch (const NetworkError &) {
            submission_unknown |= sent;
            if (attempts < 2) {
                try {
                    if(use_definition)rebuild_definition_request();else ordinary_request();
                    start();
                }catch(...) {finish(0,std::current_exception());}
            }
            else finish_admission("network_error", 2);
        } catch (...) { finish(0, std::current_exception()); }
    }
    void start() {
        RpcTraceContext trace_context(trace_parent);
        ++attempts;
        if (native_spec) check_native_capability(incarnation, *native_spec);
        else send();
    }
    void check_native_capability(const std::string &incarnation, TaskSpec spec) {
        try {
            WorkerClientRpc::async<wire::WorkerInventory, wire::Worker::Stub>(endpoint, timeout,
                session_request<wire::WorkerSession>(incarnation),
                [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                    stub.async()->Inventory(context, request, response, std::move(done));
                }, [self = shared_from_this(), spec = std::move(spec)](wire::WorkerInventory response,
                    std::exception_ptr error) {
                    if (error) { self->fail(error, false, "inventory_resource_exhausted"); return; }
                    try {
                        const auto inventory = protobuf::from_wire(response);
                        require(inventory.slots && inventory.slots <= 10000 && inventory.threads &&
                            inventory.memory_bytes && inventory.active_attempts.size() <= 4096, "invalid inventory");
                        validate_worker_resources(inventory.resource_config);
                        if(inventory.scan_preparation_protocol!=1) {self->scan_preparation=false;self->request.mutable_task()->clear_scan_keys();}
                        if (inventory.remote_protocol < 14 && std::any_of(self->request.task().files().begin(),
                            self->request.task().files().end(), [](const auto &file) { return file.shuffle_format() != 0; }))
                            throw WorkerCapabilityError("Worker lacks native Shuffle format support");
                        if (inventory.remote_protocol<13 && std::any_of(self->request.task().files().begin(),
                            self->request.task().files().end(),[](const auto &file) { return file.parquet_parts_size()!=0; }))
                            throw WorkerCapabilityError("Worker lacks multipart Shuffle protocol");
                        if(self->request.task().shuffle_reads_size() && inventory.remote_protocol<12)
                            throw WorkerCapabilityError("Worker lacks shared Shuffle dependency protocol");
                        if(self->request.task().broadcasts_size() && inventory.remote_protocol<9)
                            throw WorkerCapabilityError("Worker does not support Broadcast objects");
                        if(inventory.remote_protocol<10 && std::any_of(self->request.task().broadcasts().begin(),self->request.task().broadcasts().end(),
                            [](const auto &object){return object.empty_blocks_size()!=0;}))throw WorkerCapabilityError("Worker does not support empty broadcast proofs");
                        if (!task_protocol_compatible(spec, inventory.task_protocol))
                            throw WorkerCapabilityError("Worker does not support native fragments");
                    } catch (...) { self->finish(0, std::current_exception()); return; }
                    // Inventory uses the same incarnation fence. Admission is released by
                    // invoke_rpc_async before this callback; acquire dispatch only now.
                    self->send();
                });
        } catch (...) { fail(std::current_exception(), false, "local_rpc_busy"); }
    }
    void send() {
        RpcTraceContext trace_context(trace_parent);
        std::shared_ptr<void> lease;
        try {
            lease = acquire();
            if (!lease) { finish_admission("dispatch_permit", submission_unknown ? 2 : 1); return; }
            const auto remaining=definitions ? std::chrono::duration_cast<std::chrono::milliseconds>(expires-std::chrono::steady_clock::now()).count() : int64_t(timeout);
            if (remaining <= 0) { lease.reset(); finish_admission("submit_deadline", submission_unknown ? 2 : 1); return; }
            const int budget=static_cast<int>(std::min<int64_t>(timeout,remaining));
            if(use_definition) {
                WorkerClientRpc::async<wire::DefinitionTaskResponse,wire::Worker::Stub>(endpoint,budget,std::move(definition_request),
                    [](auto &stub,auto *context,auto *request,auto *response,auto done) {
                        stub.async()->SubmitDefinitionTask(context,request,response,std::move(done));
                    },[self=shared_from_this(),lease](wire::DefinitionTaskResponse response,std::exception_ptr error) mutable {
                        lease.reset();if(error){self->fail(error, true, "submit_resource_exhausted");return;}
                        try {
                            require(response.definition_id()==self->definition->id && response.metadata_id()==self->metadata_id,"definition acknowledgement differs");
                            if(response.missing()) {
                                require(self->reference && !response.resident() && !response.metadata_resident(),"invalid definition miss");
                                self->definitions->complete(self->definition_key,false);
                                self->ordinary_request("definition_reference_missing");self->send();return;
                            }
                            self->announce(response.resident() && (!(self->metadata || self->shared_metadata) || response.metadata_resident()));self->finish(0);
                        }catch(...){self->finish(0,std::current_exception());}
                    });return;
            }
            WorkerClientRpc::async<wire::Ack, wire::Worker::Stub>(endpoint, budget, std::move(request),
                [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                    stub.async()->SubmitTask(context, request, response, std::move(done));
                }, [self = shared_from_this(), lease](wire::Ack ack, std::exception_ptr error) mutable {
                    lease.reset();
                    if (error) { self->fail(error, true, "submit_resource_exhausted"); return; }
                    try { require(ack.state() == "accepted", "invalid submit acknowledgement"); }
                    catch (...) { self->finish(0, std::current_exception()); return; }
                    self->finish(0);
                });
        } catch (const Cancelled &) {
            lease.reset(); finish_admission("cancelled", submission_unknown ? 2 : 1);
        } catch (...) { lease.reset(); fail(std::current_exception(), true, "local_rpc_busy"); }
    }
};
void start_status(const Endpoint &endpoint, int timeout, wire::TaskRequest request,
    std::shared_ptr<WorkerReply<RemoteStatus>> reply) {
    try {
        WorkerClientRpc::async<wire::RemoteStatus, wire::Worker::Stub>(endpoint, timeout, std::move(request),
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
    return start_submit_async(incarnation, task, std::move(acquire), std::move(completed), true, {});
}
std::future<int> NetworkClient::submit_registered_async(const std::string &incarnation,
    const std::string &registration, uint32_t task_protocol, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed, uint32_t scan_preparation_protocol, std::shared_ptr<TaskDefinitionState> definitions, std::chrono::steady_clock::time_point until, bool broadcast_metadata, uint32_t remote_protocol, std::shared_ptr<const RemoteTask> owner) {
    require(!incarnation.empty() && valid_key(registration) && task.registration == registration,
        "registered Task session mismatch");
    if (task_protocol != current_task_protocol ||
        !task_protocol_compatible(task.spec, task_protocol))
        throw WorkerCapabilityError("registered Worker does not support Task protocol");
    if (std::any_of(task.files.begin(), task.files.end(), [](const auto &file) { return file.format == ShuffleFormat::DuckDB; })) {
        if (!remote_protocol)
            return start_submit_async(incarnation,task,std::move(acquire),std::move(completed),true,owner,scan_preparation_protocol==1);
        if (remote_protocol < 14) throw WorkerCapabilityError("Worker lacks native Shuffle format support");
    }
    if (std::any_of(task.files.begin(),task.files.end(),[](const auto &file) { return !file.parquet_parts.empty(); })) {
        if (!remote_protocol)
            return start_submit_async(incarnation,task,std::move(acquire),std::move(completed),true,owner,scan_preparation_protocol==1);
        if (remote_protocol<13) throw WorkerCapabilityError("Worker lacks multipart Shuffle protocol");
    }
    if (!task.shuffle_reads.empty() && !remote_protocol)
        return start_submit_async(incarnation,task,std::move(acquire),std::move(completed),true,owner,scan_preparation_protocol==1);
    if (!task.shuffle_reads.empty() && remote_protocol < 12) throw WorkerCapabilityError("Worker lacks shared Shuffle dependency protocol");
    return start_submit_async(incarnation, task, std::move(acquire), std::move(completed), false, owner, scan_preparation_protocol==1,std::move(definitions),until,broadcast_metadata);
}
std::future<int> NetworkClient::start_submit_async(const std::string &incarnation, const RemoteTask &task,
    std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed, bool probe, std::shared_ptr<const RemoteTask> owner, bool scan_preparation, std::shared_ptr<TaskDefinitionState> definitions, std::chrono::steady_clock::time_point until, bool broadcast_metadata) {
    require(!owner || owner.get() == &task, "submission snapshot owner mismatch");
    RpcTraceContext trace_context(task.log_context.trace_parent.empty()?current_rpc_trace_parent():task.log_context.trace_parent);
    validate_task_spec(task.spec);
    auto call = std::make_shared<SubmitCall>();
    call->trace_parent=current_rpc_trace_parent();
    call->endpoint = endpoint_; call->timeout = timeout_ms_; call->acquire = std::move(acquire);
    call->incarnation=incarnation;call->scan_preparation=scan_preparation;
    if (owner && (scan_preparation || task.scan_keys.empty())) call->original=std::move(owner);
    else {
        auto owned=task;
        if(!scan_preparation)owned.scan_keys.clear();
        call->original=std::make_shared<const RemoteTask>(std::move(owned));
    }
    call->definitions=std::move(definitions);call->metadata_enabled=broadcast_metadata;
    call->expires=std::min(until,std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms_*2));
    call->reply.completed = std::move(completed);
    auto result = call->reply.promise.get_future();
    if (probe && task_native_fragment(task.spec)) call->native_spec = task.spec;
    call->begin_definition();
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
        WorkerClientRpc::async<wire::Ack, wire::Worker::Stub>(endpoint_, timeout_ms_, request,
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
} // namespace lemo
