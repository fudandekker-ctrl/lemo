#pragma once
#include "cspark/common/cancellation.hpp"
#include "cspark/storage/hdfs.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <memory>
#include <optional>
namespace cspark {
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
    std::string read_metadata(const std::string &uri);
    FileFingerprint fingerprint(const std::string &uri, uint64_t expected_bytes,
                                const std::function<void()> &check);
    void request_stop();
    HdfsReadStats stats() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
