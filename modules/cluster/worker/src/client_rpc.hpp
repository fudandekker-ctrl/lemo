#pragma once
#include "lemo/transport/grpc.hpp"

namespace lemo::worker_detail {
// Private transport seam. Protocol validation, retries and admission outcomes
// stay in the Worker client; this adapter only invokes the existing RPC API.
struct WorkerClientRpc {
    template<class Response, class Stub, class Request, class Method>
    static Response call(const Endpoint &endpoint, int timeout, const Request &request, Method method,
        transport_detail::RpcClass kind = transport_detail::RpcClass::Control,
        const CancellationContext &cancelled = {}, bool wait_admission = false) {
        Response response;
        transport_detail::unary(endpoint, timeout, [&](transport_detail::ChannelSlot &slot, auto &context) {
            const auto stub = slot.stub<Stub>();
            return ((*stub).*method)(&context, request, &response);
        }, kind, cancelled, wait_admission);
        return response;
    }
    template<class Response, class Stub, class Request, class Start, class Done>
    static void async(const Endpoint &endpoint, int timeout, Request request, Start start, Done done,
        transport_detail::RpcClass kind = transport_detail::RpcClass::Control,
        const CancellationContext &cancelled = {}) {
        invoke_rpc_async<Response, Stub>(endpoint, timeout, std::move(request), std::move(start), std::move(done), kind, cancelled);
    }
};
}
