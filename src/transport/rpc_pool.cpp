#include "grpc_detail.hpp"

namespace cspark::transport_detail {
namespace {
class RpcPermit {
public:
    explicit RpcPermit(std::chrono::steady_clock::time_point expires) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (!ready_.wait_until(lock, expires, [] { return active_ < 128; }))
            throw WorkerBusy("local RPC admission timed out before request send");
        ++active_;
    }
    ~RpcPermit() {
        std::lock_guard<std::mutex> lock(mutex_);
        --active_; ready_.notify_one();
    }
private:
    static std::mutex mutex_;
    static std::condition_variable ready_;
    static size_t active_;
};
std::mutex RpcPermit::mutex_;
std::condition_variable RpcPermit::ready_;
size_t RpcPermit::active_ = 0;
struct Entry {
    std::shared_ptr<wire::Transport::Stub> stub;
    std::chrono::steady_clock::time_point used;
};
}
std::shared_ptr<wire::Transport::Stub> stub_for(const Endpoint &endpoint, bool data, RpcLookupTrace *trace) {
    static std::mutex mutex;
    static std::map<std::string, Entry> channels;
    const auto entered=std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(mutex);
    const auto acquired=std::chrono::steady_clock::now();
    if(trace)trace->lock_wait_ms=std::chrono::duration_cast<std::chrono::milliseconds>(acquired-entered).count();
    const auto key = endpoint.str() + (data ? "/data" : "/control");
    auto found = channels.find(key);
    if(trace)trace->cache_hit=found!=channels.end()?1:0;
    if (found != channels.end()) {
        found->second.used = std::chrono::steady_clock::now();
        return found->second.stub;
    }
    // Eviction drops only the cache reference: active calls retain their stub.
    if (channels.size() >= 128) {
        auto oldest = std::min_element(channels.begin(), channels.end(), [](const auto &a, const auto &b) {
            return a.second.used < b.second.used;
        });
        if(trace)trace->evicted_endpoint=oldest->first.substr(0,256);
        const auto eviction_started=std::chrono::steady_clock::now();
        channels.erase(oldest);
        if(trace)trace->eviction_ms=std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()-eviction_started).count();
    }
    grpc::ChannelArguments arguments;
    arguments.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    arguments.SetInt(GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH, static_cast<int>(metadata_limit + 1024));
    arguments.SetInt(GRPC_ARG_MAX_SEND_MESSAGE_LENGTH, static_cast<int>(metadata_limit + 1024));
    arguments.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
    arguments.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
    arguments.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 100);
    arguments.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
    const auto create_started=std::chrono::steady_clock::now();
    std::shared_ptr<wire::Transport::Stub> stub = wire::Transport::NewStub(
        grpc::CreateCustomChannel(endpoint.str(), grpc::InsecureChannelCredentials(), arguments));
    if(trace)trace->create_ms=std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()-create_started).count();
    channels.emplace(key, Entry{stub, std::chrono::steady_clock::now()});
    return stub;
}
std::string rpc(const Endpoint &endpoint, int timeout_ms, uint8_t command, const std::string &value) {
    require(value.size() <= metadata_limit, "metadata too large");
    grpc::ClientContext context;
    context.set_wait_for_ready(true);
    deadline(context, timeout_ms);
    RpcPermit permit(std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms));
    auto stub = stub_for(endpoint);
    wire::Request request;
    request.set_command(command); request.set_body(value);
    wire::Response response;
    check_status(stub->Call(&context, request, &response));
    require(response.body().size() <= metadata_limit, "metadata too large");
    if (response.status() == 2) throw NetworkError(response.body());
    if (response.status() == 3) throw WorkerBusy(response.body());
    require(response.status() == 0, response.body());
    return response.body();
}
} // namespace cspark::transport_detail
