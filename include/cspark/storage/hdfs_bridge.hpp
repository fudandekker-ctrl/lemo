#pragma once
#include "cspark/storage/hdfs.hpp"
#include <filesystem>
#include <memory>
#include <optional>
namespace cspark {
// Per-process loopback adapter for DuckDB httpfs HEAD/Range requests. Register
// exact immutable HDFS files, then retain the bridge through query completion.
// This is not an external HTTP service or a table snapshot manager.
class HdfsRangeBridge {
public:
    HdfsRangeBridge(WebHdfsReader reader, const std::filesystem::path &temporary_directory);
    ~HdfsRangeBridge();
    HdfsRangeBridge(const HdfsRangeBridge &) = delete;
    HdfsRangeBridge &operator=(const HdfsRangeBridge &) = delete;
    // Interrupt client sockets, metadata queries and in-flight WebHDFS reads.
    void request_stop();
    HdfsReadStats stats() const noexcept;
    // Exact nonempty metadata object, <=8 MiB; verifies status before/after.
    std::string read_metadata(const std::string &uri);
    std::string location(const std::string &uri, std::optional<uint64_t> expected_bytes = {});
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
