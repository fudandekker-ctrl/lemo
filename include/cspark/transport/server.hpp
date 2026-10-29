#pragma once
#include "cspark/transport/endpoint.hpp"
#include <filesystem>
#include <functional>
#include <memory>

namespace cspark {
struct RpcResponse {
    uint8_t status = 0;
    std::string body;
};
struct ConnectionStats {
    uint64_t accepted = 0, requests = 0;
    size_t active = 0, idle = 0;
};
using RpcHandler = std::function<RpcResponse(uint8_t, const std::string &)>;
// Bounded-thread transport and artifact hosting. Handlers must be installed before start().
class NetworkServer {
public:
    NetworkServer(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                  std::function<std::string(const std::string &)> service = {});
    ~NetworkServer();
    NetworkServer(const NetworkServer &) = delete;
    NetworkServer &operator=(const NetworkServer &) = delete;
    Endpoint endpoint() const;
    std::string incarnation() const;
    ConnectionStats connection_stats() const;
    void set_rpc_handler(RpcHandler handler, std::function<uint64_t()> executions = {});
    void publish(const std::string &key, const std::filesystem::path &file);
    // Expose an immutable file segment as an ordinary complete artifact. Offset
    // and length stay server-local; clients cannot request arbitrary ranges.
    void publish_segment(const std::string &key, const std::filesystem::path &file,
                         uint64_t offset, uint64_t bytes);
    // Revoke new reads immediately. False retains registrations until existing
    // senders release them; callers must retain payloads/quota and retry.
    bool erase_artifacts(const std::string &prefix);
    // Installed before start(). Called outside the transport lock when the last
    // sender of a revoked key exits (success or failure). Cleanup may retry here.
    void set_artifact_drained_handler(std::function<void(const std::string &)> handler);
    void start();
    void stop();
    void join();
    void wait();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
