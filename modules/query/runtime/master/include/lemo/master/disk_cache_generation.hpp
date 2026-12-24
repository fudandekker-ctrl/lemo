#pragma once

#include "lemo/common/fingerprint.hpp"
#include "lemo/common/schema.hpp"
#include "lemo/protocol/remote_task.hpp"
#include <memory>
#include <optional>
#include <vector>

namespace lemo {
class NetworkCoordinator;
namespace master_detail { class DiskCacheFill; }

// One explicit DISK_ONLY cache instance, owned by the cache lifecycle. All
// calls must retain its lifetime. File locations are derived from the
// coordinator's selected outputs, and do not participate in Attempt selection.
class DiskCacheGeneration {
public:
    struct Partition {
        RemoteFile file;
        FileFingerprint fingerprint;
        TaskIdentity attempt;
    };
    struct Statistics {
        uint64_t bytes = 0;
        uint64_t rows = 0;
    };

    explicit DiskCacheGeneration(uint32_t partitions);
    ~DiskCacheGeneration();
    DiskCacheGeneration(const DiskCacheGeneration &) = delete;
    DiskCacheGeneration &operator=(const DiskCacheGeneration &) = delete;

    std::optional<Partition> partition(uint32_t) const;
    uint64_t identity() const;
    uint32_t partition_count() const;
    // Complete selected partition files, measured in stored Parquet bytes.
    std::optional<Statistics> statistics() const;
    // Exact physical schema of the cached Result, including storage names.
    std::optional<StorageSchema> storage_schema() const;
    // Immutable planning metadata for a read already associated with this
    // generation. It remains usable after retirement but grants no file read.
    std::optional<StorageSchema> sealed_storage_schema() const;
    bool retired() const noexcept;
    void retire() noexcept;
    // Refuse new reads immediately. A false return retains unfinished Worker
    // release obligations so the lifecycle owner can retry.
    bool release();
private:
    friend class NetworkCoordinator;
    friend class master_detail::DiskCacheFill;
    // Stop serving this exact generation without issuing Worker RPCs.
    void retire_failed_read() const noexcept;
    struct State;
    std::unique_ptr<State> state_;
};
} // namespace lemo
