#include "cspark/transport/rpc_trace.hpp"
#include "cspark/common/async_log.hpp"
#include <grpcpp/create_channel.h>
#include <grpcpp/support/client_interceptor.h>
#include <grpcpp/support/server_interceptor.h>
#include <algorithm>
#include <chrono>
#include <map>
#include <mutex>
#include <random>
#include <unistd.h>

namespace cspark {
namespace {
thread_local std::string active_parent;
thread_local std::vector<RpcTaskTraceLink> active_links;
std::string identifier() {
    // Re-seed per process: PG backends fork before creating the gRPC runtime.
    thread_local int pid = 0;
    thread_local std::mt19937_64 random;
    if (pid != getpid()) {
        std::random_device seed;
        random.seed((uint64_t(seed()) << 32) ^ seed() ^ uint64_t(getpid()));
        pid = getpid();
    }
    uint64_t value;
    do { value = random(); } while (!value);
    static constexpr char hex[]="0123456789abcdef";
    std::string out(16,'0');
    for(int i=15;i>=0;--i){out[i]=hex[value&15];value>>=4;}
    return out;
}
const std::string &process_identity() {
    static const std::string value=[] {
        char host[256]={};
        if(gethostname(host,sizeof(host)-1)!=0)std::copy_n("unknown",7,host);
        return std::string(host)+":"+std::to_string(getpid())+":"+identifier();
    }();
    return value;
}

}
bool valid_rpc_trace_parent(const std::string &value) noexcept {
    if (value.size() != 55 || value.compare(0,3,"00-") || value[35]!='-' || value[52]!='-' ||
        value.compare(53,2,"01")) return false;
    for (size_t i=3;i<52;++i) if (i!=35 && !((value[i]>='0' && value[i]<='9') || (value[i]>='a' && value[i]<='f'))) return false;
    return value.find_first_not_of('0',3)<35 && value.find_first_not_of('0',36)<52;
}
std::string new_rpc_trace_parent(const std::string &parent) {
    if (!cspark_query_trace_enabled()) return {};
    return "00-" + (valid_rpc_trace_parent(parent) ? parent.substr(3,32) : identifier()+identifier()) + "-" + identifier() + "-01";
}
std::string current_rpc_trace_parent() noexcept {
    if(!cspark_query_trace_enabled())return {};
    try{return active_parent;}catch(...){return {};}
}
RpcTraceContext::RpcTraceContext(std::string parent) noexcept
    : previous_(std::move(active_parent)), previous_decision_(cspark_query_trace_exchange(valid_rpc_trace_parent(parent) ? 1 : 0)) {
    active_parent = valid_rpc_trace_parent(parent) ? std::move(parent) : std::string{};
}
RpcTraceContext::~RpcTraceContext() noexcept { active_parent=std::move(previous_); cspark_query_trace_exchange(previous_decision_); }
RpcTaskTraceLinks::RpcTaskTraceLinks(std::vector<RpcTaskTraceLink> links) noexcept : previous_(std::move(active_links)) { active_links=std::move(links); }
RpcTaskTraceLinks::~RpcTaskTraceLinks() noexcept { active_links=std::move(previous_); }
void rpc_task_trace_link(const std::string &submission,const std::string &query,
    unsigned stage,unsigned task,unsigned attempt,const std::string &state) noexcept {
    if (!cspark_query_trace_enabled()) return;
    try {
        const auto current=current_rpc_trace_parent();
        if (!valid_rpc_trace_parent(submission) || !valid_rpc_trace_parent(current)) return;
        LogRecord row("transport","rpc","DEBUG","rpc_task_link");
        row.field("message","").field("trace_id",current.substr(3,32)).field("span_id",current.substr(36,16))
            .field("linked_trace_id",submission.substr(3,32)).field("linked_span_id",submission.substr(36,16))
            .field("query_id",query).field("stage_id",uint64_t(stage)).field("task_id",uint64_t(task))
            .field("attempt_id",uint64_t(attempt)).field("state",state).field("pid",uint64_t(getpid())).field("process",process_identity());
        emit_log(std::clog,log_message(std::move(row)));
    } catch (...) {}
}
namespace transport_detail {
namespace {
using Hooks=grpc::experimental::InterceptionHookPoints;
using Methods=grpc::experimental::InterceptorBatchMethods;
std::mutex contexts_mutex;
std::map<const grpc::ServerContextBase *,std::string> contexts;
struct Span {
    std::string parent, identity, method, side;
    std::chrono::steady_clock::time_point begin=std::chrono::steady_clock::now();
    uint64_t epoch=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    bool ended=false;
    void end(int status, bool observed=true) noexcept {
        if (ended || identity.empty()) return;
        ended=true;
        try {
            LogRecord row("transport","rpc","DEBUG","rpc_span");
            row.field("message","").field("trace_id",identity.substr(3,32)).field("span_id",identity.substr(36,16))
                .field("parent_span_id",valid_rpc_trace_parent(parent)?parent.substr(36,16):"")
                .field("method",method).field("side",side).field("begin_unix_ns",epoch)
                .field("begin_steady_ns",uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(begin.time_since_epoch()).count()))
                .field("duration_ns",uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-begin).count()))
                .field("grpc_status",uint64_t(status)).field("status_observed",uint64_t(observed)).field("pid",uint64_t(getpid())).field("process",process_identity());
            emit_log(std::clog,log_message(std::move(row)));
        } catch (...) {}
    }
};
class ClientTrace final : public grpc::experimental::Interceptor {
public:
    explicit ClientTrace(grpc::experimental::ClientRpcInfo *info) {
        span_.parent=current_rpc_trace_parent();span_.identity=new_rpc_trace_parent(span_.parent);
        span_.method=info->method();span_.side="CLIENT";
        RpcTraceContext context(span_.identity);
        for (const auto &link:active_links) rpc_task_trace_link(link.submission,link.query,link.stage,link.task,link.attempt,link.state);
    }
    ~ClientTrace() override { span_.end(int(grpc::StatusCode::UNKNOWN),false); }
    void Intercept(Methods *methods) override {
        try {
            if (methods->QueryInterceptionHookPoint(Hooks::PRE_SEND_INITIAL_METADATA))
                methods->GetSendInitialMetadata()->emplace("traceparent",span_.identity);
            if (methods->QueryInterceptionHookPoint(Hooks::POST_RECV_STATUS)) span_.end(methods->GetRecvStatus()->error_code());
        } catch (...) {}
        methods->Proceed();
    }
private:
    Span span_;
};
class ClientFactory final : public grpc::experimental::ClientInterceptorFactoryInterface {
    grpc::experimental::Interceptor *CreateClientInterceptor(grpc::experimental::ClientRpcInfo *info) override {
        if (!cspark_query_trace_enabled()) return nullptr;
        try { return new ClientTrace(info); } catch (...) { return nullptr; }
    }
};
class ServerTrace final : public grpc::experimental::Interceptor {
public:
    explicit ServerTrace(grpc::experimental::ServerRpcInfo *info) : context_(info->server_context()) {
        span_.method=info->method();span_.side="SERVER";
    }
    ~ServerTrace() override {
        // Destruction follows the RPC lifecycle, including cancelled calls.
        span_.end(status_,status_observed_);
        std::lock_guard<std::mutex> lock(contexts_mutex);contexts.erase(context_);
    }
    void Intercept(Methods *methods) override {
        try {
            if (methods->QueryInterceptionHookPoint(Hooks::POST_RECV_INITIAL_METADATA)) {
                const auto *metadata=methods->GetRecvInitialMetadata();
                auto it=metadata->find("traceparent");
                if (it!=metadata->end() && it->second.size()==55) span_.parent=std::string(it->second.data(),it->second.size());
                RpcTraceContext incoming(span_.parent);
                span_.identity=new_rpc_trace_parent(span_.parent);
                std::lock_guard<std::mutex> lock(contexts_mutex);contexts[context_]=span_.identity;
            }
            if (methods->QueryInterceptionHookPoint(Hooks::PRE_SEND_STATUS)) {status_=methods->GetSendStatus().error_code();status_observed_=true;}
        } catch (...) {}
        methods->Proceed();
    }
private:
    grpc::ServerContextBase *context_;
    Span span_;
    int status_=int(grpc::StatusCode::UNKNOWN);
    bool status_observed_=false;
};
class ServerFactory final : public grpc::experimental::ServerInterceptorFactoryInterface {
    grpc::experimental::Interceptor *CreateServerInterceptor(grpc::experimental::ServerRpcInfo *info) override {
        try { return new ServerTrace(info); } catch (...) { return nullptr; }
    }
};
}
std::shared_ptr<grpc::Channel> traced_channel(const std::string &target,
    const std::shared_ptr<grpc::ChannelCredentials> &credentials,const grpc::ChannelArguments &arguments) {
    std::vector<std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>> factories;
    factories.emplace_back(new ClientFactory);
    return grpc::experimental::CreateCustomChannelWithInterceptors(target,credentials,arguments,std::move(factories));
}
void install_rpc_trace(grpc::ServerBuilder &builder) {
    std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>> factories;
    factories.emplace_back(new ServerFactory);
    builder.experimental().SetInterceptorCreators(std::move(factories));
}
std::string server_rpc_trace_parent(const grpc::ServerContextBase *context) noexcept {
    try { std::lock_guard<std::mutex> lock(contexts_mutex);const auto it=contexts.find(context);return it==contexts.end()?std::string{}:it->second; } catch (...) { return {}; }
}
}
}
