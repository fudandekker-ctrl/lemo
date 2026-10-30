#include "cspark/transport/client.hpp"
#include "grpc_detail.hpp"

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
RpcClient::RpcClient(Endpoint endpoint, int timeout_ms) : endpoint_(std::move(endpoint)), timeout_ms_(timeout_ms) {
    require(timeout_ms > 0, "timeout must be positive");
}
std::string RpcClient::health() {
    wire::HealthResponse response;
    unary(endpoint_,timeout_ms_,[&](auto channel,auto &context){return wire::Transport::NewStub(channel)->Health(&context,wire::Empty{},&response);});
    return response.incarnation();
}
NetworkStats RpcClient::stats() {
    wire::TransportStats response;
    unary(endpoint_,timeout_ms_,[&](auto channel,auto &context){return wire::Transport::NewStub(channel)->Stats(&context,wire::Empty{},&response);});
    return {response.files_sent(),response.bytes_sent(),response.executions()};
}
void RpcClient::download(const std::string &key, uint64_t bytes, const fs::path &destination,
    const std::function<void()> &check_cancelled) {
    if (check_cancelled) check_cancelled();
    require(valid_key(key), "invalid artifact key");
    grpc::ClientContext context;
    context.set_wait_for_ready(true);
    // A large artifact has an idle-progress timeout, not a short whole-file
    // deadline. The watchdog also bounds connection/header waits.
    struct ProgressTimeout {
        grpc::ClientContext &context;
        std::mutex mutex;
        std::condition_variable changed;
        std::chrono::steady_clock::time_point progress = std::chrono::steady_clock::now();
        bool done = false;
        std::thread thread;
        ProgressTimeout(grpc::ClientContext &value, int timeout) : context(value), thread([this, timeout] {
            std::unique_lock<std::mutex> lock(mutex);
            while (!done) {
                const auto expires = progress + std::chrono::milliseconds(timeout);
                if (changed.wait_until(lock, expires) == std::cv_status::timeout &&
                    !done && std::chrono::steady_clock::now() >= progress + std::chrono::milliseconds(timeout)) {
                    context.TryCancel(); return;
                }
            }
        }) {}
        void received() {
            std::lock_guard<std::mutex> lock(mutex);
            progress = std::chrono::steady_clock::now(); changed.notify_one();
        }
        ~ProgressTimeout() {
            { std::lock_guard<std::mutex> lock(mutex); done = true; }
            changed.notify_one(); thread.join();
        }
    } progress(context, timeout_ms_);
    auto stub = stub_for(endpoint_, true);
    wire::ArtifactRequest request;
    request.set_key(key); request.set_expected_bytes(bytes);
    const fs::path temporary = destination.string() + ".download";
    require(!fs::exists(destination), "download destination exists");
    std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
    require(bool(out), "cannot create download destination");
    try {
        auto reader = stub->Download(&context, request);
        wire::ArtifactChunk chunk;
        uint64_t remaining = bytes;
        while (reader->Read(&chunk)) {
            progress.received();
            if (check_cancelled) check_cancelled();
            require(!chunk.data().empty() && chunk.data().size() <= 65536 && chunk.data().size() <= remaining,
                    "invalid artifact chunk");
            out.write(chunk.data().data(), static_cast<std::streamsize>(chunk.data().size()));
            require(bool(out), "cannot write download");
            remaining -= chunk.data().size();
        }
        check_status(reader->Finish());
        require(remaining == 0, "artifact size mismatch");
        if (check_cancelled) check_cancelled();
        out.close();
        require(bool(out), "cannot finish download");
        fs::rename(temporary, destination);
    } catch (...) {
        context.TryCancel();
        out.close();
        fs::remove(temporary);
        throw;
    }
}

} // namespace cspark
