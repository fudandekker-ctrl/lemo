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
    void set_rpc_handler(RpcHandler handler, std::function<uint64_t()> executions = {});
    void publish(const std::string &key, const std::filesystem::path &file);
    void erase_artifacts(const std::string &prefix);
    void start();
    void stop();
    void join();
    void wait();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
