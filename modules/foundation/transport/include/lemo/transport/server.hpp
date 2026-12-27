#pragma once
#include "lemo/common/file_segments.hpp"
#include "lemo/common/managed_buffer.hpp"
#include "lemo/common/log_context.hpp"
#include "lemo/transport/endpoint.hpp"
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace grpc { class Service; class CallbackServerContext; class ServerUnaryReactor; }

namespace lemo {
struct LocalArtifact {
    std::filesystem::path file;
    uint64_t offset=0,bytes=0;
    std::shared_ptr<void> hold; // Server must outlive this read lease.
    std::string sha256; // Optional receipt of a closed immutable published segment.
    FileSegmentList segments;
    std::shared_ptr<const ManagedBuffer> buffer; // Optional immutable residency; no file required.
};
struct ConnectionStats {
    uint64_t requests = 0;
    size_t active = 0, active_files = 0;
};
enum class RpcDispatch { Control, Lifecycle, Heartbeat };
struct ServerOptions {
    size_t connection_limit = 128, pending_limit = 32;
    unsigned rpc_threads = 6;
    unsigned lifecycle_threads = 2;
    size_t lifecycle_pending_limit = 32;
    size_t artifact_read_bytes = 1024*1024; // Bounded disk read; wire messages remain <=64 KiB.
    unsigned heartbeat_threads = 0; // Opt in only for roles serving heartbeat reports.
    size_t heartbeat_pending_limit = 32;
};
// gRPC transport with separate bounded control and artifact work pools. Handlers must be installed before start().
struct ArtifactPublication {
    std::string key;
    std::filesystem::path file;
    uint64_t offset = 0;
    std::optional<uint64_t> bytes;
    std::shared_ptr<const LogContext> log_context = {};
    std::string sha256; // Caller owns the completed immutable payload and its receipt.
    FileSegmentList segments;
    std::shared_ptr<const ManagedBuffer> buffer; // Optional immutable residency; no file required.
};
class NetworkServer {
public:
    NetworkServer(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                  ServerOptions options = {});
    ~NetworkServer();
    NetworkServer(const NetworkServer &) = delete;
    NetworkServer &operator=(const NetworkServer &) = delete;
    // The advertised port is available after start().
    Endpoint endpoint() const;
    std::string incarnation() const;
    ConnectionStats connection_stats() const;
    void set_execution_counter(std::function<uint64_t()> executions);
    void publish(const std::string &key, const std::filesystem::path &file,
                 std::shared_ptr<const LogContext> log_context = {});
    // Expose an immutable file segment as an ordinary complete artifact. Offset
    // and length stay server-local; clients cannot request arbitrary ranges.
    void publish_segment(const std::string &key, const std::filesystem::path &file,
                         uint64_t offset, uint64_t bytes, std::shared_ptr<const LogContext> log_context = {});
    // Validate and register all files atomically against readers and revocation.
    // Failure preserves existing registrations and exposes none of this batch.
    void publish_segments(const std::vector<ArtifactPublication> &files);
    // The same atomic publication/revocation contract as file artifacts.
    void publish_buffer(const std::string &key, std::shared_ptr<const ManagedBuffer> buffer,
                        std::string sha256 = {}, std::shared_ptr<const LogContext> log_context = {});
    void publish_batch(const std::vector<std::pair<std::string, std::filesystem::path>> &files);
    // Observe only file bytes already being revalidated, outside the server
    // lock. Discard staged bytes on any failure, including a digest mismatch.
    std::optional<LocalArtifact> acquire_local_artifact(const std::string &key,uint64_t expected_bytes,
        const std::function<void()> &check_cancelled = {},
        const std::function<void(std::string_view)> &observe = {});
    // Revoke new reads immediately. False retains registrations until existing
    // senders release them; callers must retain payloads/quota and retry.
    bool erase_artifacts(const std::string &prefix);
    // Installed before start(). Called outside the transport lock when the last
    // sender of a revoked key exits (success or failure). Cleanup may retry here.
    void set_artifact_drained_handler(std::function<void(const std::string &)> handler);
    void add_service(grpc::Service *service);
    grpc::ServerUnaryReactor *dispatch(grpc::CallbackServerContext *context, std::function<void()> work, RpcDispatch kind = RpcDispatch::Control);
    // Bind the exclusive endpoint before recovery. Normal dispatch remains
    // closed until the owner installs the recovered state.
    void start(std::function<void()> recover = {});
    void stop();
    void join();
    void wait();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
