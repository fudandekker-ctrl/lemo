#pragma once
#include <cstdint>
#include <atomic>
#include <memory>
#include <string>

namespace cspark {
// Logical hdfs://authority/absolute-path identity; WebHDFS HTTP endpoint is
// configured separately (the HDFS RPC port is not its HTTP port).
void validate_hdfs_uri(const std::string &uri);
struct HdfsReadStats {
    uint64_t status_requests = 0, range_requests = 0, failed_requests = 0;
    uint64_t status_ns = 0, range_ns = 0, range_bytes = 0;
};
class WebHdfsReader {
public:
    // HTTP(S) NameNode/HttpFS endpoint, exact logical authority, optional simple
    // user.name. No credentials or endpoint rewriting enter task identities.
    WebHdfsReader(std::string endpoint, std::string authority, std::string user = {});
    // Permanent, thread-safe cancellation. Copies share the same stop state.
    void request_stop() const noexcept;
    HdfsReadStats stats() const noexcept;
    // Bounded raw FileStatus JSON; caller must validate its fields before use.
    std::string status_json(const std::string &uri) const;
    // Exact nonempty range, max 8 MiB; rejects short reads and non-200 status.
    std::string read_range(const std::string &uri, uint64_t offset, uint64_t length) const;
private:
    struct ReadSession;
    std::shared_ptr<ReadSession> session_;
    struct Counters {
        std::atomic<uint64_t> status_requests{0}, range_requests{0}, failed_requests{0};
        std::atomic<uint64_t> status_ns{0}, range_ns{0}, range_bytes{0};
    };
    std::shared_ptr<Counters> counters_ = std::make_shared<Counters>();
    std::string measured_get(const std::string &url, uint64_t length, bool range) const;
    std::string endpoint_, authority_, user_;
    std::shared_ptr<std::atomic<bool>> stopped_ = std::make_shared<std::atomic<bool>>(false);
    std::string url(const std::string &uri, const std::string &operation) const;
};
} // namespace cspark
