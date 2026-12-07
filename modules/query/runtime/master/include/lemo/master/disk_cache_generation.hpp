#pragma once

#include "lemo/common/fingerprint.hpp"
#include "lemo/protocol/remote_task.hpp"
#include <memory>
#include <optional>
#include <vector>

namespace lemo {
class NetworkCoordinator;
namespace master_detail { class DiskCacheFill; }

// One explicit DISK_ONLY cache instance, owned by the cache lifecycle. All
// calls must be serialized by that owner. File locations are derived from the
// coordinator's selected outputs, and do not participate in Attempt selection.
class DiskCacheGeneration {
public:
    struct Partition {
        RemoteFile file;
        FileFingerprint fingerprint;
        TaskIdentity attempt;
    };

    explicit DiskCacheGeneration(uint32_t partitions);
    ~DiskCacheGeneration();
    DiskCacheGeneration(const DiskCacheGeneration &) = delete;
    DiskCacheGeneration &operator=(const DiskCacheGeneration &) = delete;

    std::optional<Partition> partition(uint32_t) const;
    // Refuse new reads immediately. A false return retains unfinished Worker
    // release obligations so the lifecycle owner can retry.
    bool release();
private:
    friend class NetworkCoordinator;
    friend class master_detail::DiskCacheFill;
    struct State;
    std::unique_ptr<State> state_;
};
} // namespace lemo
