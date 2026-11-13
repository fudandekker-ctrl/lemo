#pragma once
#include "cspark/common/cancellation.hpp"
#include "cspark/transport/endpoint.hpp"
#include <cstddef>
#include <filesystem>
#include <functional>
#include <memory>
#include <vector>
#include <exception>

namespace cspark {
// Eligible for a bounded restart of the same immutable artifact transfer.
class RetryableNetworkError : public NetworkError {
public:
    using NetworkError::NetworkError;
};

// Process-local unowned channel budget, shared by all three RPC domains.
void configure_rpc_channel_cache(size_t capacity);
size_t rpc_channel_cache_capacity();
// Retain this peer's lazily created channel in each RPC domain until the last
// owner leaves. The configured cache capacity bounds only unowned channels.
// This is transport ownership, never membership or permission to send a Task.
std::shared_ptr<void> retain_rpc_peer(const Endpoint &endpoint);

struct NetworkStats {
    uint64_t files_sent = 0;
    uint64_t bytes_sent = 0;
    uint64_t executions = 0;
};

struct ArtifactReadRequest { std::string key; uint64_t bytes; };

// Shared gRPC unary calls and streaming artifact transfer; no query/task execution dependency.
class RpcClient {
public:
    explicit RpcClient(Endpoint endpoint, int timeout_ms = 500);
    std::string health();
    Endpoint endpoint() const { return endpoint_; }
    int timeout_ms() const { return timeout_ms_; }
    NetworkStats stats();
    // Consume bounded transport chunks without a mandatory disk copy.
    void read_artifact(const std::string &key, uint64_t bytes,
        const std::function<void(const char *, size_t)> &consume,
        const CancellationContext &check_cancelled = {});
    // Per-slot completion survives a later stream failure. Callbacks run on the
    // caller; returning/throwing always drains the RPC. No batch owns a thread.
    void read_artifacts(const std::vector<ArtifactReadRequest> &requests,
        const std::function<void(size_t,const char *,size_t)> &consume,
        const std::function<void(size_t,std::exception_ptr)> &completed,
        const CancellationContext &check_cancelled = {});
    void download(const std::string &key, uint64_t bytes, const std::filesystem::path &destination,
        const CancellationContext &check_cancelled = {},
        const std::function<void(const char *,size_t)> &observe = {});
protected:
    Endpoint endpoint_;
    int timeout_ms_;
};
} // namespace cspark
