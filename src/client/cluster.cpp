#include "cspark/client/cluster.hpp"
#include "../protocol/result_wire.hpp"
#include "../plan/query_wire.hpp"
#include "cspark/common/wire_text.hpp"
namespace cspark {
namespace {
wire::QueryId query_id(const std::string &id) {wire::QueryId request;request.set_request_id(id);return request;}
void accepted(const wire::Ack &ack,const char *expected) {wire_text::require(ack.state()==expected,"invalid cluster acknowledgement");}
}
std::string ClusterClient::describe_native(const std::string &principal,const std::string &analysis) {
    wire_text::require(!principal.empty() && principal.size()<=256 && analysis.size()<=512*1024,"invalid native description request");
    wire::NativeDescribeRequest request;request.set_principal(principal);request.set_analysis(analysis);
    const auto response=call<wire::NativeDescribeResponse>(request,&wire::Cluster::Stub::DescribeNative);
    if(response.has_error())throw ResultFetchError(response.error().sqlstate(),response.error().message());
    auto result=response.result();
    wire_text::require(result.size()<=512*1024,"native description response too large");return result;
}
std::string ClusterClient::explain_plan(const std::string &principal,uint32_t partitions,const std::string &plan) {
    wire_text::require(!principal.empty() && principal.size()<=256 && partitions>0 && partitions<=10000 && plan.size()<=512*1024,"invalid plan explanation request");
    wire::PlanExplanationRequest request;request.set_principal(principal);request.set_partitions(partitions);request.set_plan(plan);
    const auto response=call<wire::PlanExplanationResponse>(request,&wire::Cluster::Stub::ExplainPlan);
    if(response.has_error())throw ResultFetchError(response.error().sqlstate(),response.error().message());
    auto result=response.description();
    wire_text::require(result.size()<=512*1024,"plan explanation response too large");return result;
}
void ClusterClient::submit_plan(const std::string &id,uint32_t partitions,const std::string &principal,const NativeQuery &plan,bool cursor) {
    validate_native_query(plan);wire::SubmitPlanRequest request;request.set_request_id(id);request.set_partitions(partitions);
    request.set_principal(principal);*request.mutable_plan()=protobuf::to_wire(plan);
    accepted(call<wire::Ack>(request,cursor?&wire::Cluster::Stub::SubmitCursorPlan:&wire::Cluster::Stub::SubmitPlan),"accepted");
}
void ClusterClient::submit_write(const std::string &id,uint32_t partitions,const std::string &principal,const StatementPlan &plan) {
    wire_text::require(plan.insert_target.has_value(),"missing write target");
    wire::SubmitWritePlanRequest request;request.set_request_id(id);request.set_partitions(partitions);request.set_principal(principal);
    *request.mutable_query()=protobuf::to_wire(plan.query);*request.mutable_target()=protobuf::to_wire(*plan.insert_target);
    accepted(call<wire::Ack>(request,&wire::Cluster::Stub::SubmitWritePlan),"accepted");
}
void ClusterClient::submit_sql(const std::string &id,uint32_t partitions,const std::string &sql) {
    wire::SubmitSqlRequest request;request.set_request_id(id);request.set_partitions(partitions);request.set_sql(sql);
    accepted(call<wire::Ack>(request,&wire::Cluster::Stub::SubmitSql),"accepted");
}
QueryStatus ClusterClient::query_status(const std::string &id) {
    auto value=protobuf::from_wire(call<wire::QueryStatus>(query_id(id),&wire::Cluster::Stub::QueryStatus));
    wire_text::require(value.id==id,"query status identity mismatch");return value;
}
wire::QueryArtifact ClusterClient::query_artifact(const std::string &id) {return call<wire::QueryArtifact>(query_id(id),&wire::Cluster::Stub::QueryArtifact);}
bool ClusterClient::cancel_query(const std::string &id) {
    const auto state=call<wire::Ack>(query_id(id),&wire::Cluster::Stub::CancelQuery, transport_detail::RpcClass::Lifecycle).state();
    wire_text::require(state=="accepted" || state=="terminal","invalid cancel acknowledgement");return state=="accepted";
}
void ClusterClient::release_query(const std::string &id) {accepted(call<wire::Ack>(query_id(id),&wire::Cluster::Stub::ReleaseQuery, transport_detail::RpcClass::Lifecycle),"released");}
std::vector<SourceBinding> ClusterClient::read_context(const std::string &principal,const std::vector<std::string> &sources) {
    wire::ReadContextRequest request;request.set_principal(principal);for(const auto &source:sources)request.add_sources(source);
    const auto response=call<wire::ReadContextResponse>(request,&wire::Cluster::Stub::ReadContext);
    wire_text::require(static_cast<size_t>(response.bindings_size())==sources.size(),"read context count mismatch");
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
    wire_text::require(response.sequence()==sequence && response.result_case()!=wire::FetchBatchResponse::RESULT_NOT_SET,"invalid fetch response");
    if(response.has_pending())wire_text::require(response.pending(),"invalid pending response");
    if(response.has_error()) {
        const auto &error=response.error();const auto &state=error.sqlstate();
        wire_text::require(state.size()==5 && state!="00000" && state.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")==std::string::npos &&
            error.message().size()<=4096 && error.message().find('\0')==std::string::npos,"invalid result error");
        throw ResultFetchError(state,error.message());
    }
    return response;
}
void ClusterClient::close_result(const std::string &id,const std::string &cursor) {
    wire::CloseResultRequest request;request.set_request_id(id);request.set_cursor_id(cursor);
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
