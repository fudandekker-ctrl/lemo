#pragma once
#include <cstdint>
#include <atomic>
#include <memory>
#include <string>
#include <filesystem>
#include <stdexcept>
#include "lemo/storage/immutable_file.hpp"

namespace lemo {
class HdfsObjectNotFound : public std::runtime_error {
public:
    HdfsObjectNotFound() : std::runtime_error("HDFS: object not found") {}
};
// Logical hdfs://authority/absolute-path identity; WebHDFS HTTP endpoint is
// configured separately (the HDFS RPC port is not its HTTP port).
void validate_hdfs_uri(const std::string &uri);
struct HdfsReadStats {
    uint64_t status_requests = 0, range_requests = 0, failed_requests = 0;
    uint64_t status_ns = 0, range_ns = 0, range_bytes = 0;
    // Native range subintervals, cumulative across concurrent calls; not wall time.
    uint64_t range_connect_ns = 0, range_open_ns = 0, range_lock_ns = 0, range_read_ns = 0;
    uint64_t range_wait_ns = 0, range_waits = 0, range_limit = 0, range_peak = 0;
};
class WebHdfsReader {
public:
    // HTTP(S) NameNode/HttpFS endpoint, exact logical authority, optional simple
    // user.name. No credentials or endpoint rewriting enter task identities.
    WebHdfsReader(std::string endpoint, std::string authority, std::string user = {});
    // Permanent, thread-safe cancellation. Copies share the same stop state.
    void request_stop() const noexcept;
    HdfsReadStats stats() const noexcept;
    // Independent connection; cancellation and accounting remain shared.
    WebHdfsReader independent_reader() const;
    // Bounded raw FileStatus JSON; caller must validate its fields before use.
    // With a 404 body receiver, return an empty status and let the caller verify the error document.
    std::string status_json(const std::string &uri, std::string *not_found_body = nullptr) const;
    std::string listing_json(const std::string &uri) const;
    std::string located_blocks_json(const std::string &uri) const;
    // Exact nonempty range, max 8 MiB; rejects short reads and non-200 status.
    std::string read_range(const std::string &uri, uint64_t offset, uint64_t length) const;
    // Synchronous exact read. Discard the caller-owned buffer on failure.
    void read_range_into(const std::string &uri, uint64_t offset, void *buffer, uint64_t length) const;
    // Private query-result namespace only. CREATE never overwrites an existing
    // file; DELETE is exact and nonrecursive. Not a table commit protocol.
    // dispatched covers the DataNode CREATE, not the NameNode redirect lookup.
    void create_result(const std::string &uri, const std::filesystem::path &source,
        const std::atomic<bool> *stop = nullptr, bool *dispatched = nullptr) const;
    void delete_result(const std::string &uri) const;
    FileFingerprint fingerprint_result(const std::string &uri, uint64_t bytes,
        const std::function<void()> &check) const;
private:
    struct ReadSession;
    std::shared_ptr<ReadSession> session_;
    struct Counters {
        std::atomic<uint64_t> status_requests{0}, range_requests{0}, failed_requests{0};
        std::atomic<uint64_t> status_ns{0}, range_ns{0}, range_bytes{0};
    };
    std::shared_ptr<Counters> counters_ = std::make_shared<Counters>();
    std::string measured_get(const std::string &url, uint64_t length, bool range,
                             std::string *not_found_body = nullptr, void *buffer = nullptr) const;
    std::string endpoint_, authority_, user_;
    std::shared_ptr<std::atomic<bool>> stopped_ = std::make_shared<std::atomic<bool>>(false);
    std::string url(const std::string &uri, const std::string &operation) const;
    std::string range_url(const std::string &uri, uint64_t offset, uint64_t length) const;
};
} // namespace lemo
