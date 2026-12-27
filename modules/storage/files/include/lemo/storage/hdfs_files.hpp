#pragma once
#include "lemo/common/cancellation.hpp"
#include "lemo/storage/hdfs.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <memory>
#include <optional>
namespace lemo {
class DuckDBExecutor;
// Process-local read capabilities. A session may be attached to multiple DuckDB
// instances; each opened handle retains its stopped state through callback drain.
class HdfsReadSession {
public:
    HdfsReadSession();
    HdfsReadSession(std::string endpoint, std::string authority, std::string user = {});
    ~HdfsReadSession();
    HdfsReadSession(const HdfsReadSession &) = delete;
    HdfsReadSession &operator=(const HdfsReadSession &) = delete;
    void configure(DuckDBExecutor &executor);
    std::string location(const std::string &uri, std::optional<uint64_t> expected_bytes = {});
    // Live native results can reuse the Parquet footer without a digest pass.
    std::string direct_result_location(const std::string &uri, uint64_t expected_bytes);
    std::string read_metadata(const std::string &uri);
    // Supplying the published digest allows this session to reuse the matching
    // result's tail. The caller must still validate the returned receipt.
    FileFingerprint fingerprint(const std::string &uri, uint64_t expected_bytes,
                                const std::function<void()> &check, const std::string &reuse_if_sha256 = {});
    void request_stop();
    HdfsReadStats stats() const;
private:
    std::string register_location(const std::string &uri, std::optional<uint64_t> expected_bytes, bool direct);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
