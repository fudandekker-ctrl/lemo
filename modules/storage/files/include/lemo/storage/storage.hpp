#pragma once
#include "lemo/storage/uri.hpp"
#include "lemo/executor/executor.hpp"
#include <filesystem>
#include <memory>
#include <optional>
#include <vector>

namespace lemo {
// A process-local scan lease. Logical URIs stay in plans; returned locations
// are valid only while this session is alive. Backend setup and cancellation
// are owned here, not by Task planning or fragment execution.
struct ScanReadStats {
    uint64_t status_requests = 0, range_requests = 0, failed_requests = 0;
    uint64_t status_ns = 0, range_ns = 0, range_bytes = 0;
    // Native range subintervals, cumulative across concurrent calls; not wall time.
    uint64_t range_connect_ns = 0, range_open_ns = 0, range_lock_ns = 0, range_read_ns = 0;
    uint64_t range_wait_ns = 0, range_waits = 0, range_limit = 0, range_peak = 0;
};
class StorageScanSession {
public:
    StorageScanSession(DuckDBExecutor &executor, const std::vector<std::string> &uris);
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
void configure_httpfs(DuckDBExecutor &executor);
// Uses process-local configuration; credentials never enter plans or protocols.
void configure_s3(DuckDBExecutor &executor);
} // namespace lemo
