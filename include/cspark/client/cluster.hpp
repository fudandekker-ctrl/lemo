#pragma once
#include "cspark/transport/client.hpp"
#include "cspark/transport/grpc.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/protocol/query_status.hpp"
#include "cspark/protocol/result_batch.hpp"
#include "cspark/protocol/write_result.hpp"
#include <transport.grpc.pb.h>
namespace cspark {
class ClusterClient : public RpcClient {
public:
    using RpcClient::RpcClient;
    template<class Response,class Request,class Method>
    Response call(const Request &request,Method method) {
        return invoke_rpc<Response,wire::Cluster::Stub>(endpoint_,timeout_ms_,request,method);
    }
    std::string describe_native(const std::string &principal,const std::string &analysis);
    std::string explain_plan(const std::string &principal,uint32_t partitions,const std::string &plan);
    void submit_plan(const std::string &id,uint32_t partitions,const std::string &principal,const BoundPlan &plan,bool cursor=false);
    void submit_write(const std::string &id,uint32_t partitions,const std::string &principal,const StatementPlan &plan);
    void submit_sql(const std::string &id,uint32_t partitions,const std::string &sql);
    QueryStatus query_status(const std::string &id);
    wire::QueryArtifact query_artifact(const std::string &id);
    bool cancel_query(const std::string &id);
    void release_query(const std::string &id);
    std::vector<BoundPlan> read_context(const std::string &principal,const std::vector<std::string> &sources);
    ResultDescriptor open_result(const std::string &id,const std::string &cursor,const ResultLimits &limits);
    wire::FetchBatchResponse fetch_batch(const std::string &id,const std::string &cursor,uint64_t sequence);
    void close_result(const std::string &id,const std::string &cursor);
    WriteResult write_result(const std::string &id);
    std::string diagnostics();
    wire::SourcesResponse sources();
    wire::ObservationsResponse observe();
    wire::WorkerRegistrationResponse register_worker(const std::string &id,const std::string &incarnation,const Endpoint &endpoint);
};
}
