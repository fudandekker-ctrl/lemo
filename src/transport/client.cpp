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
    if (check_cancelled) check_cancelled();
    require(valid_key(key), "invalid artifact key");
    auto socket = connect_to(endpoint_, timeout_ms_);
    request(socket.fd, file_command, key);
    const auto response = read_header(socket.fd);
    if (response.first != 0) throw NetworkError(body(socket.fd, response.second));
    if (response.second != bytes) throw NetworkError("artifact size mismatch");
    const fs::path temporary = destination.string() + ".download";
    require(!fs::exists(destination), "download destination exists");
    std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
    require(bool(out), "cannot create download destination");
    try {
        char buffer[65536];
        uint64_t remaining = bytes;
        while (remaining) {
            if (check_cancelled) check_cancelled();
            const auto size = static_cast<size_t>(std::min<uint64_t>(remaining, sizeof(buffer)));
            receive(socket.fd, buffer, size);
            out.write(buffer, size);
            require(bool(out), "cannot write download");
            remaining -= size;
        }
        if (check_cancelled) check_cancelled();
        out.close();
        require(bool(out), "cannot finish download");
        fs::rename(temporary, destination);
    } catch (...) {
        out.close();
        fs::remove(temporary);
        throw;
    }
}

} // namespace cspark
