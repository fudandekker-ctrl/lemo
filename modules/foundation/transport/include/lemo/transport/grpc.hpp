#pragma once
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/transport/endpoint.hpp"
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/support/status.h>
#include <functional>
#include <memory>
#include <map>
#include <mutex>
#include <typeindex>
#include <utility>
#include <string>
#include <chrono>
#include <exception>
namespace lemo::transport_detail {
enum class RpcClass { Control, Lifecycle };
// One endpoint and transport domain. Generated stubs hold only channel and
// method state. Requests, contexts and cancellation belong to individual RPCs.
class ChannelSlot final {
public:
    explicit ChannelSlot(std::string peer) : peer_(std::move(peer)) {}
    std::shared_ptr<grpc::Channel> channel();
    template<class Stub> std::shared_ptr<Stub> stub() {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::type_index key(typeid(Stub));
        const auto found = stubs_.find(key);
        if (found != stubs_.end()) return std::static_pointer_cast<Stub>(found->second);
        auto value = std::make_shared<Stub>(channel_locked());
        stubs_.emplace(key, value);
        return value;
    }
private:
    std::shared_ptr<grpc::Channel> channel_locked();
    const std::string peer_;
    std::mutex mutex_;
    std::shared_ptr<grpc::Channel> channel_;
    std::map<std::type_index, std::shared_ptr<void>> stubs_;
};
std::shared_ptr<ChannelSlot> channel_slot_for(const Endpoint &, bool data = false, bool lifecycle = false);
std::shared_ptr<grpc::Channel> channel_for(const Endpoint &endpoint, bool data = false, bool lifecycle = false);
std::shared_ptr<void> admit_rpc(const Endpoint &endpoint, RpcClass kind);
std::shared_ptr<void> admit_rpc_until(const Endpoint &,RpcClass,std::chrono::steady_clock::time_point,
    const CancellationContext &);
void check_rpc_status(const grpc::Status &status);
void unary(const Endpoint &endpoint,int timeout_ms,
    const std::function<grpc::Status(ChannelSlot &, grpc::ClientContext &)> &call,
    RpcClass kind = RpcClass::Control, const CancellationContext &cancelled = {},bool wait_admission = false);
}
namespace lemo {
class RpcStatusError : public std::runtime_error {
public:
    grpc::Status status;
    explicit RpcStatusError(grpc::Status value) : std::runtime_error(value.error_message()),status(std::move(value)) {}
};
// Request, response, context, stub and admission survive through the callback.
// Completion handlers must only deliver replies, never run blocking role work.
template<class Response, class Stub, class Request, class Start, class Done>
void invoke_rpc_async(const Endpoint &endpoint, int timeout_ms, Request request,
    Start start, Done done, transport_detail::RpcClass kind = transport_detail::RpcClass::Control,
    const CancellationContext &cancelled = {}) {
    struct Call {
        grpc::ClientContext context;
        Request request;
        Response response;
        std::shared_ptr<Stub> stub;
        std::shared_ptr<void> admission;
        std::string trace_parent=current_rpc_trace_parent();
        std::shared_ptr<void> cancellation;
        Call(transport_detail::ChannelSlot &slot, Request value, std::shared_ptr<void> permit)
            : request(std::move(value)), stub(slot.stub<Stub>()), admission(std::move(permit)) {}
    };
    if (timeout_ms <= 0) throw std::invalid_argument("timeout must be positive");
    cancelled();
    const auto expires = std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms);
    auto permit = transport_detail::admit_rpc(endpoint, kind);
    auto slot = transport_detail::channel_slot_for(endpoint, false, kind == transport_detail::RpcClass::Lifecycle);
    auto call = std::make_shared<Call>(*slot, std::move(request), std::move(permit));
    call->context.set_wait_for_ready(true);
    call->context.set_deadline(expires);
    call->cancellation=cancelled.subscribe([context=&call->context] {context->TryCancel();});
    start(*call->stub, &call->context, &call->request, &call->response,
        [call, cancelled, done = std::move(done)](grpc::Status status) mutable {
            RpcTraceContext trace_context(call->trace_parent);
            std::exception_ptr error;
            call->cancellation.reset();
            try { cancelled(); transport_detail::check_rpc_status(status); } catch (...) { error = std::current_exception(); }
            call->admission.reset();
            done(std::move(call->response), error);
        });
}
// Typed generated methods share channel caching, admission and total deadlines.
template<class Response,class Stub,class Request,class Method>
Response invoke_rpc(const Endpoint &endpoint,int timeout_ms,const Request &request,Method method,
    transport_detail::RpcClass kind = transport_detail::RpcClass::Control,
    const CancellationContext &cancelled = {}) {
    Response response;
    transport_detail::unary(endpoint,timeout_ms,[&](transport_detail::ChannelSlot &slot, auto &context) {
        const auto stub = slot.stub<Stub>();
        return ((*stub).*method)(&context,request,&response);
    }, kind, cancelled);
    return response;
}
}
