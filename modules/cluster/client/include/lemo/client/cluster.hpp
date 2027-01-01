#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/transport/client.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/protocol/query_status.hpp"
#include "lemo/protocol/result_batch.hpp"
#include "lemo/protocol/write_result.hpp"
#include <transport.grpc.pb.h>
#include <future>
#include <optional>
namespace lemo {
class ClusterClient : public RpcClient {
public:
    using RpcClient::RpcClient;
    template<class Response, class Request, class Start>
    std::future<Response> call_lifecycle_async(Request request, Start start, std::function<void()> completed = {}) {
        auto reply = std::make_shared<std::promise<Response>>();
        auto result = reply->get_future();
        try {
            invoke_rpc_async<Response, wire::Cluster::Stub>(endpoint_, timeout_ms_, std::move(request), std::move(start),
                [reply, completed](Response response, std::exception_ptr error) {
                    if (error) reply->set_exception(error); else reply->set_value(std::move(response));
                    try { if (completed) completed(); } catch (...) {}
                }, transport_detail::RpcClass::Lifecycle);
        } catch (...) {
            reply->set_exception(std::current_exception());
            try { if (completed) completed(); } catch (...) {}
        }
        return result;
    }
    template<class Response,class Request,class Method>
    Response call(const Request &request,Method method, transport_detail::RpcClass kind = transport_detail::RpcClass::Control, const CancellationContext &cancelled = {}) {
        return invoke_rpc<Response,wire::Cluster::Stub>(endpoint_,timeout_ms_,request,method,kind,cancelled);
    }
    std::string describe_native(const std::string &principal,const std::string &analysis);
    std::string explain_plan(const std::string &principal,uint32_t partitions,const std::string &plan);
    std::string submit_plan(uint32_t partitions,const std::string &principal,const NativeQuery &plan,bool cursor=false);
    std::string submit_write(const std::string &operation,uint32_t partitions,const std::string &principal,const StatementPlan &plan,bool pg_receipt=false);
    QueryStatus query_status(const std::string &id,const CancellationContext &cancelled = {});
    QueryStatus wait_query(const std::string &id,uint32_t wait_ms,const CancellationContext &cancelled = {});
    wire::QueryArtifact query_artifact(const std::string &id);
    bool cancel_query(const std::string &id);
    void release_query(const std::string &id);
    std::vector<SourceBinding> read_context(const std::string &principal,const std::vector<std::string> &sources,
        const wire::ProjectionHello *hello = nullptr, wire::ProjectionGrant *grant = nullptr);
    std::string submit_projection(uint32_t partitions, const std::string &principal, wire::SignedProjection);
    std::string explain_projection(uint32_t partitions, const std::string &principal, wire::SignedProjection);
    ResultDescriptor open_result(const std::string &id,const std::string &cursor,const ResultLimits &limits);
    wire::FetchBatchResponse fetch_batch(const std::string &id,const std::string &cursor,uint64_t sequence);
    std::future<wire::FetchBatchResponse> fetch_batch_async(const std::string &id,const std::string &cursor,
        uint64_t sequence,const CancellationContext &cancelled,std::function<void()> completed);
    void close_result(const std::string &id,const std::string &cursor, uint32_t retain_ms = 0);
    WriteResult write_result(const std::string &id);
    std::string diagnostics();
    wire::SourcesResponse sources();
    wire::ObservationsResponse observe();
    wire::WorkerRegistrationResponse register_worker(const std::string &id,const std::string &incarnation,const Endpoint &endpoint);
};
}
