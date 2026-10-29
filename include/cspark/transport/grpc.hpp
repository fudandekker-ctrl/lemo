#pragma once
#include "cspark/transport/endpoint.hpp"
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/support/status.h>
#include <functional>
namespace cspark::transport_detail {
void unary(const Endpoint &endpoint,int timeout_ms,
    const std::function<grpc::Status(std::shared_ptr<grpc::Channel>,grpc::ClientContext &)> &call);
}
namespace cspark {
class RpcStatusError : public std::runtime_error {
public:
    grpc::Status status;
    explicit RpcStatusError(grpc::Status value) : std::runtime_error(value.error_message()),status(std::move(value)) {}
};
// Typed generated methods share channel caching, admission and total deadlines.
template<class Response,class Stub,class Request,class Method>
Response invoke_rpc(const Endpoint &endpoint,int timeout_ms,const Request &request,Method method) {
    Response response;
    transport_detail::unary(endpoint,timeout_ms,[&](auto channel,auto &context) {
        Stub stub(channel);
        return (stub.*method)(&context,request,&response);
    });
    return response;
}
}
