#pragma once
#include "detail.hpp"
#include "cspark/transport/grpc.hpp"
#include <grpcpp/grpcpp.h>
#include <transport.grpc.pb.h>

namespace cspark::transport_detail {
struct RpcLookupTrace {
    int cache_hit = -1;
    int64_t lock_wait_ms = -1, eviction_ms = -1, create_ms = -1;
    std::string evicted_endpoint;
};
std::shared_ptr<grpc::Channel> channel_for(const Endpoint &endpoint, bool data = false, RpcLookupTrace *trace = nullptr);
void unary(const Endpoint &endpoint, int timeout_ms,
    const std::function<grpc::Status(std::shared_ptr<grpc::Channel>, grpc::ClientContext &)> &call);

// gRPC objects are created lazily in the process that makes the call. PG's
// postmaster never initializes this runtime; backend helpers run after fork.
std::shared_ptr<wire::Transport::Stub> stub_for(const Endpoint &endpoint, bool data = false, RpcLookupTrace *trace = nullptr);
inline void check_status(const grpc::Status &status, bool typed = false) {
    if (status.ok()) return;
    if (status.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED) throw WorkerBusy(status.error_message());
    if (typed && status.error_code() != grpc::StatusCode::UNAVAILABLE &&
        status.error_code() != grpc::StatusCode::DEADLINE_EXCEEDED && status.error_code() != grpc::StatusCode::CANCELLED &&
        status.error_code() != grpc::StatusCode::INTERNAL) throw RpcStatusError(status);
    if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT) throw std::runtime_error(status.error_message());
    throw NetworkError(status.error_message());
}
inline void deadline(grpc::ClientContext &context, int timeout_ms) {
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms));
}
} // namespace cspark::transport_detail
