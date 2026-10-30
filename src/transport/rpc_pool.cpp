#include "grpc_detail.hpp"
#include "cspark/transport/client.hpp"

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
size_t configured_capacity() {
    const auto *text = std::getenv("CSPARK_RPC_CHANNEL_CACHE_CAPACITY");
    if (!text) return 128;
    size_t value = 0;
    const auto end = text + std::strlen(text);
    const auto parsed = std::from_chars(text, end, value);
    if (parsed.ec != std::errc{} || parsed.ptr != end || !value || value > 131072)
        throw std::invalid_argument("CSPARK_RPC_CHANNEL_CACHE_CAPACITY must be 1..131072");
    return value;
}
std::atomic<size_t> &cache_capacity() {
    static std::atomic<size_t> value{configured_capacity()};
    return value;
}
struct Entry {
    std::shared_ptr<grpc::Channel> channel;
    std::chrono::steady_clock::time_point used;
};
}
std::shared_ptr<grpc::Channel> channel_for(const Endpoint &endpoint, bool data, RpcLookupTrace *trace) {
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
        return found->second.channel;
    }
    // Eviction drops only the cache reference: active calls retain their stub.
    while (channels.size() >= cache_capacity().load()) {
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
    auto channel = grpc::CreateCustomChannel(endpoint.str(), grpc::InsecureChannelCredentials(), arguments);
    if(trace)trace->create_ms=std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()-create_started).count();
    channels.emplace(key, Entry{channel, std::chrono::steady_clock::now()});
    return channel;
}
std::shared_ptr<wire::Transport::Stub> stub_for(const Endpoint &endpoint, bool data, RpcLookupTrace *trace) {
    return wire::Transport::NewStub(channel_for(endpoint, data, trace));
}
void unary(const Endpoint &endpoint, int timeout_ms,
    const std::function<grpc::Status(std::shared_ptr<grpc::Channel>, grpc::ClientContext &)> &call) {
    grpc::ClientContext context;
    context.set_wait_for_ready(true);
    deadline(context, timeout_ms);
    RpcPermit permit(std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms));
    check_status(call(channel_for(endpoint), context), true);
}
} // namespace cspark::transport_detail

namespace cspark {
void configure_rpc_channel_cache(size_t capacity) {
    if (!capacity || capacity > 131072) throw std::invalid_argument("RPC channel cache capacity must be 1..131072");
    transport_detail::cache_capacity().store(capacity);
}
size_t rpc_channel_cache_capacity() { return transport_detail::cache_capacity().load(); }
} // namespace cspark
