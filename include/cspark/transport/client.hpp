#pragma once
#include "cspark/transport/endpoint.hpp"
#include <cstddef>
#include <filesystem>
#include <functional>

namespace cspark {
// Process-local cache capacity, shared by control and data channels. Configure before use.
void configure_rpc_channel_cache(size_t capacity);
size_t rpc_channel_cache_capacity();

struct NetworkStats {
    uint64_t files_sent = 0;
    uint64_t bytes_sent = 0;
    uint64_t executions = 0;
};

// Shared gRPC unary calls and streaming artifact transfer; no query/task execution dependency.
class RpcClient {
public:
    explicit RpcClient(Endpoint endpoint, int timeout_ms = 500);
    std::string health();
    Endpoint endpoint() const { return endpoint_; }
    int timeout_ms() const { return timeout_ms_; }
    NetworkStats stats();
    void download(const std::string &key, uint64_t bytes, const std::filesystem::path &destination,
        const std::function<void()> &check_cancelled = {});
protected:
    Endpoint endpoint_;
    int timeout_ms_;
};
} // namespace cspark
