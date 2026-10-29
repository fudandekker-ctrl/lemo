#include "cspark/transport/client.hpp"
#include "detail.hpp"

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
RpcClient::RpcClient(Endpoint endpoint, int timeout_ms) : endpoint_(std::move(endpoint)), timeout_ms_(timeout_ms) {
    require(timeout_ms > 0, "timeout must be positive");
}
std::string RpcClient::health() { return rpc(endpoint_, timeout_ms_, health_command, ""); }
std::string RpcClient::service(const std::string &value) { return rpc(endpoint_, timeout_ms_, service_command, value); }
NetworkStats RpcClient::stats() {
    std::istringstream in(rpc(endpoint_, timeout_ms_, stats_command, ""));
    std::string files, bytes, executions;
    require(bool(in >> files >> bytes >> executions), "bad stats response");
    NetworkStats stats{integer(files, UINT64_MAX), integer(bytes, UINT64_MAX), integer(executions, UINT64_MAX)};
    finish(in);
    return stats;
}
void RpcClient::download(const std::string &key, uint64_t bytes, const fs::path &destination,
    const std::function<void()> &check_cancelled) {
    transport_detail::download(endpoint_, timeout_ms_, key, bytes, destination, check_cancelled);
}

} // namespace cspark
