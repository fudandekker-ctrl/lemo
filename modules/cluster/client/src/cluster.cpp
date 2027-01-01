#include "lemo/common/query_partitions.h"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/plan/query_wire.hpp"
#include "lemo/common/wire_text.hpp"
#include <algorithm>
#include <chrono>
#include <thread>
namespace lemo {
namespace {
// Only metadata reads rejected before admission may be replayed. Each attempt
// consumes the original call budget; never apply this to query/write submission.
template<class Response, class Request, class Method>
Response metadata_read(const Endpoint &endpoint, int timeout_ms, const Request &request, Method method) {
    using namespace std::chrono;
    const auto deadline = steady_clock::now() + milliseconds(timeout_ms);
    int remaining = timeout_ms;
    for (unsigned attempt = 0;; ++attempt) {
        try {
            return invoke_rpc<Response,wire::Cluster::Stub>(endpoint,remaining,request,method);
        } catch (const WorkerBusy &) {
            if (attempt == 7) throw;
            const auto delay = milliseconds(std::min(2u << attempt, 20u));
            if (steady_clock::now() + delay + milliseconds(1) >= deadline) throw;
            std::this_thread::sleep_for(delay);
            remaining = static_cast<int>(duration_cast<milliseconds>(deadline - steady_clock::now()).count());
            if (remaining <= 0) throw;
        }
    }
}
wire::QueryId query_id(const std::string &id) {wire::QueryId request;request.set_request_id(id);return request;}
void accepted(const wire::Ack &ack,const char *expected) {wire_text::require(ack.state()==expected,"invalid cluster acknowledgement");}
void validate_fetch(const wire::FetchBatchResponse &response,uint64_t sequence) {
    wire_text::require(response.sequence()==sequence && (response.has_batch() || response.has_error()),"invalid fetch response");
    if(response.has_error()) {
        const auto &error=response.error();const auto &state=error.sqlstate();
        wire_text::require(state.size()==5 && state!="00000" && state.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")==std::string::npos &&
            error.message().size()<=4096 && error.message().find('\0')==std::string::npos,"invalid result error");
        throw ResultFetchError(state,error.message());
    }
}

}
std::string ClusterClient::describe_native(const std::string &principal,const std::string &analysis) {
    wire_text::require(!principal.empty() && principal.size()<=256 && analysis.size()<=512*1024,"invalid native description request");
    wire::NativeDescribeRequest request;request.set_principal(principal);request.set_analysis(analysis);
    const auto response=metadata_read<wire::NativeDescribeResponse>(endpoint_,timeout_ms_,request,&wire::Cluster::Stub::DescribeNative);
    if(response.has_error())throw ResultFetchError(response.error().sqlstate(),response.error().message());
    auto result=response.result();
    wire_text::require(result.size()<=512*1024,"native description response too large");return result;
}
std::string ClusterClient::explain_plan(const std::string &principal,uint32_t partitions,const std::string &plan) {
    wire_text::require(valid_query_partitions(partitions), query_partitions_error);
    wire_text::require(!principal.empty() && principal.size()<=256 && plan.size()<=512*1024,"invalid plan explanation request");
    wire::PlanExplanationRequest request;request.set_principal(principal);request.set_partitions(partitions);request.set_plan(plan);
    const auto response=metadata_read<wire::PlanExplanationResponse>(endpoint_,timeout_ms_,request,&wire::Cluster::Stub::ExplainPlan);
    if(response.has_error())throw ResultFetchError(response.error().sqlstate(),response.error().message());
    auto result=response.description();
    wire_text::require(result.size()<=512*1024,"plan explanation response too large");return result;
}
std::string ClusterClient::submit_plan(uint32_t partitions,const std::string &principal,const NativeQuery &plan,bool cursor) {
    wire_text::require(valid_query_partitions(partitions), query_partitions_error);
    validate_native_query(plan);wire::SubmitPlanRequest request;request.set_submission_version(1);request.set_partitions(partitions);
    request.set_principal(principal);*request.mutable_plan()=protobuf::to_wire(plan);
    const auto response=call<wire::QuerySubmission>(request,cursor?&wire::Cluster::Stub::SubmitCursorPlan:&wire::Cluster::Stub::SubmitPlan);
    wire_text::require(!response.query_id().empty(),"missing server query ID");return response.query_id();
}
std::string ClusterClient::submit_write(const std::string &operation,uint32_t partitions,const std::string &principal,const StatementPlan &plan,bool pg_receipt) {
    wire_text::require(valid_query_partitions(partitions), query_partitions_error);
    wire_text::require(plan.insert_target.has_value(),"missing write target");
    validate_statement(plan);
    wire::SubmitWritePlanRequest request;request.set_submission_version(plan.preserve_import_file ? 10 : !plan.import_files.empty() ? 9 : plan.overwrite_scope ? 8 : plan.rewrite_partition ? 7 : !plan.rewrite_files.empty() ? 6 : plan.cow_update ? 5 : plan.cow_delete ? 4 : pg_receipt ? 3 :
        plan.overwrite_partitions.empty() ? 1 : 2);request.set_operation_id(operation);
    if (plan.overwrite_scope) {
        *request.mutable_overwrite_scope() = protobuf::to_wire(*plan.overwrite_scope);
        request.set_pg_receipt(pg_receipt);
    }
    for (const auto &file : plan.import_files) request.add_import_files(file);
    request.set_preserve_import_file(plan.preserve_import_file);
    if (plan.rewrite_partition) request.set_rewrite_partition(*plan.rewrite_partition);
    for (const auto &file : plan.rewrite_files) request.add_rewrite_files(file);
    if (plan.cow_delete) {
        request.mutable_cow_delete()->set_field_id(plan.cow_delete->field_id);
        request.mutable_cow_delete()->set_value(plan.cow_delete->value);
        request.set_pg_receipt(pg_receipt);
    }
    for (const auto key : plan.overwrite_partitions) request.add_overwrite_partitions(key);request.set_partitions(partitions);request.set_principal(principal);
    *request.mutable_query()=protobuf::to_wire(plan.query);*request.mutable_target()=protobuf::to_wire(*plan.insert_target);
    const auto response=call<wire::QuerySubmission>(request,&wire::Cluster::Stub::SubmitWritePlan);
    wire_text::require(!response.query_id().empty(),"missing server query ID");return response.query_id();
}
QueryStatus ClusterClient::query_status(const std::string &id,const CancellationContext &cancelled) {
    auto value=protobuf::from_wire(call<wire::QueryStatus>(query_id(id),&wire::Cluster::Stub::QueryStatus,transport_detail::RpcClass::Control,cancelled));
    wire_text::require(value.id==id,"query status identity mismatch");return value;
}
QueryStatus ClusterClient::wait_query(const std::string &id,uint32_t wait_ms,const CancellationContext &cancelled) {
    wire_text::require(wait_ms>0 && wait_ms<=1000,"query wait must be 1..1000ms");
    wire::WaitQueryRequest request;request.set_request_id(id);request.set_wait_ms(wait_ms);
    // Deferred observations have their own server admission and use control
    // channels so outstanding waits cannot exhaust cancellation/renewal permits.
    return protobuf::from_wire(call<wire::QueryStatus>(request,&wire::Cluster::Stub::WaitQuery,transport_detail::RpcClass::Control,cancelled));
}
wire::QueryArtifact ClusterClient::query_artifact(const std::string &id) {
    auto request = query_id(id);
    return call<wire::QueryArtifact>(request, &wire::Cluster::Stub::QueryArtifact);
}
bool ClusterClient::cancel_query(const std::string &id) {
    const auto state=call<wire::Ack>(query_id(id),&wire::Cluster::Stub::CancelQuery, transport_detail::RpcClass::Lifecycle).state();
    wire_text::require(state=="accepted" || state=="terminal","invalid cancel acknowledgement");return state=="accepted";
}
void ClusterClient::release_query(const std::string &id) {accepted(call<wire::Ack>(query_id(id),&wire::Cluster::Stub::ReleaseQuery, transport_detail::RpcClass::Lifecycle),"released");}
std::string ClusterClient::submit_projection(uint32_t partitions, const std::string &principal,
        wire::SignedProjection projection) {
    wire::SubmitPlanRequest request;
    request.set_submission_version(2);
    request.set_partitions(partitions);
    request.set_principal(principal);
    *request.mutable_projection() = std::move(projection);
    const auto response = call<wire::QuerySubmission>(request, &wire::Cluster::Stub::SubmitCursorPlan);
    wire_text::require(!response.query_id().empty(), "missing server query ID");
    return response.query_id();
}

std::string ClusterClient::explain_projection(uint32_t partitions, const std::string &principal,
        wire::SignedProjection projection) {
    wire::PlanExplanationRequest request;
    request.set_partitions(partitions);
    request.set_principal(principal);
    *request.mutable_projection() = std::move(projection);
    // This metadata operation consumes a ticket. Never replay a busy/lost reply.
    const auto response = call<wire::PlanExplanationResponse>(request, &wire::Cluster::Stub::ExplainPlan);
    if (response.has_error()) throw ResultFetchError(response.error().sqlstate(), response.error().message());
    wire_text::require(response.description().size() <= 512 * 1024, "plan explanation response too large");
    return response.description();
}

std::vector<SourceBinding> ClusterClient::read_context(const std::string &principal,const std::vector<std::string> &sources,
        const wire::ProjectionHello *hello, wire::ProjectionGrant *grant) {
    wire::ReadContextRequest request;request.set_principal(principal);for(const auto &source:sources)request.add_sources(source);
    if (hello) *request.mutable_projection() = *hello;
    const auto response=metadata_read<wire::ReadContextResponse>(endpoint_,timeout_ms_,request,&wire::Cluster::Stub::ReadContext);
    wire_text::require(static_cast<size_t>(response.bindings_size())==sources.size(),"read context count mismatch");
    if (grant) *grant = response.projection();
    std::vector<SourceBinding> result;for(const auto &binding:response.bindings()){result.push_back(protobuf::from_wire(binding));validate_source_binding(result.back());}
    return result;
}
ResultDescriptor ClusterClient::open_result(const std::string &id,const std::string &cursor,const ResultLimits &limits) {
    limits.validate();wire::OpenResultRequest request;request.set_request_id(id);request.set_cursor_id(cursor);
    request.mutable_limits()->set_rows(limits.rows);request.mutable_limits()->set_bytes(limits.bytes);
    return protobuf::from_wire(call<wire::ResultDescriptor>(request,&wire::Cluster::Stub::OpenResult));
}
wire::FetchBatchResponse ClusterClient::fetch_batch(const std::string &id,const std::string &cursor,uint64_t sequence) {
    wire::FetchBatchRequest request;request.set_request_id(id);request.set_cursor_id(cursor);request.set_sequence(sequence);
    auto response=call<wire::FetchBatchResponse>(request,&wire::Cluster::Stub::FetchBatch);
    validate_fetch(response,sequence);
    return response;
}
std::future<wire::FetchBatchResponse> ClusterClient::fetch_batch_async(const std::string &id,const std::string &cursor,
    uint64_t sequence,const CancellationContext &cancelled,std::function<void()> completed) {
    wire::FetchBatchRequest request;request.set_request_id(id);request.set_cursor_id(cursor);request.set_sequence(sequence);
    auto promise=std::make_shared<std::promise<wire::FetchBatchResponse>>();auto future=promise->get_future();
    invoke_rpc_async<wire::FetchBatchResponse,wire::Cluster::Stub>(endpoint_,timeout_ms_,std::move(request),
        [](auto &stub,auto *context,auto *request,auto *response,auto done) {stub.async()->FetchBatch(context,request,response,std::move(done));},
        [promise,sequence,completed=std::move(completed)](wire::FetchBatchResponse response,std::exception_ptr error) {
            try {if(error)std::rethrow_exception(error);validate_fetch(response,sequence);promise->set_value(std::move(response));}
            catch(...) {promise->set_exception(std::current_exception());}
            if(completed)completed();
        },transport_detail::RpcClass::Control,cancelled);
    return future;
}

void ClusterClient::close_result(const std::string &id,const std::string &cursor, uint32_t retain_ms) {
    wire::CloseResultRequest request;request.set_retain_ms(retain_ms);request.set_request_id(id);request.set_cursor_id(cursor);
    accepted(call<wire::Ack>(request,&wire::Cluster::Stub::CloseResult, transport_detail::RpcClass::Lifecycle),"closed");
}
WriteResult ClusterClient::write_result(const std::string &id) {return protobuf::from_wire(call<wire::WriteResult>(query_id(id),&wire::Cluster::Stub::WriteResult));}
std::string ClusterClient::diagnostics() {return call<wire::DiagnosticResponse>(wire::Empty{},&wire::Cluster::Stub::Diagnostics).text();}
wire::SourcesResponse ClusterClient::sources() {return call<wire::SourcesResponse>(wire::Empty{},&wire::Cluster::Stub::Sources);}
wire::ObservationsResponse ClusterClient::observe() {return call<wire::ObservationsResponse>(wire::Empty{},&wire::Cluster::Stub::Observe);}
wire::WorkerRegistrationResponse ClusterClient::register_worker(const std::string &id,const std::string &incarnation,const Endpoint &endpoint) {
    wire::WorkerRegistrationRequest request;request.set_worker_id(id);request.set_incarnation(incarnation);
    request.mutable_endpoint()->set_host(endpoint.host);request.mutable_endpoint()->set_port(endpoint.port);
    return call<wire::WorkerRegistrationResponse>(request,&wire::Cluster::Stub::RegisterWorker);
}
}
