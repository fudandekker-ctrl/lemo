#pragma once
#include "cspark/storage/uri.hpp"
#include "cspark/executor/executor.hpp"
#include <filesystem>
#include <memory>
#include <optional>
#include <vector>

namespace cspark {
// A process-local scan lease. Logical URIs stay in plans; returned locations
// are valid only while this session is alive. Backend setup and cancellation
// are owned here, not by Task planning or fragment execution.
struct ScanReadStats {
    uint64_t status_requests = 0, range_requests = 0, failed_requests = 0;
    uint64_t status_ns = 0, range_ns = 0, range_bytes = 0;
};
class StorageScanSession {
public:
    StorageScanSession(DuckDBExecutor &executor, const std::filesystem::path &temporary,
        const std::vector<std::string> &uris);
    ~StorageScanSession();
    StorageScanSession(const StorageScanSession &) = delete;
    StorageScanSession &operator=(const StorageScanSession &) = delete;
    std::string location(const std::string &uri);
    void request_stop();
    std::optional<ScanReadStats> read_stats() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
// Empty for local mode; cluster requires an exact S3/HDFS private result prefix.
// Validation only: does not contact storage or create files.
std::string query_result_storage_root();
void configure_httpfs(DuckDBExecutor &executor, const std::filesystem::path &extension_directory = {});
// Uses process-local configuration; credentials never enter plans or protocols.
void configure_s3(DuckDBExecutor &executor, const std::filesystem::path &extension_directory = {});
} // namespace cspark
