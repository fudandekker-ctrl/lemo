#pragma once
#include "cspark/common/rpc_trace.hpp"
#include <grpcpp/channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>

namespace cspark::transport_detail {
std::shared_ptr<grpc::Channel> traced_channel(const std::string &target,
    const std::shared_ptr<grpc::ChannelCredentials> &credentials, const grpc::ChannelArguments &arguments);
void install_rpc_trace(grpc::ServerBuilder &builder);
std::string server_rpc_trace_parent(const grpc::ServerContextBase *context) noexcept;
}
